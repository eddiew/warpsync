use jsonwebtoken::{errors::ErrorKind, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use warpsync_protocol::SliceId;

/// Authentication and token verification errors.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AuthError {
    #[error("invalid token: {0}")]
    InvalidToken(String),
    #[error("token expired")]
    Expired,
    #[error("failed to sign token: {0}")]
    SigningFailed(String),
    #[error("authorization check failed: {0}")]
    AuthorizerFailed(String),
}

/// Verified claims extracted from a client's authentication token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedClaims {
    pub subject: String,
    pub slices: Vec<SliceId>,
    pub expires_at_ms: u64,
}

/// Verifies client WebSocket `Hello` tokens and returns granted slices + expiry.
pub trait TokenVerifier: Send + Sync {
    fn verify(&self, token: &str) -> Result<VerifiedClaims, AuthError>;
}

/// Dynamically authorizes whether an authenticated `subject` may subscribe to `slice`.
pub trait SliceAuthorizer: Send + Sync {
    fn authorize<'a>(
        &'a self,
        subject: &'a str,
        slice: &'a SliceId,
    ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>>;

    /// Evicts any cached authorization decisions for `slice`.
    fn invalidate_slice(&self, _slice: &SliceId) {}

    /// Evicts any cached authorization decisions for `subject`.
    fn invalidate_subject(&self, _subject: &str) {}

    /// Evicts any cached authorization decision for the exact `(slice, subject)` pair.
    ///
    /// Defaults to [`Self::invalidate_subject`] as a safe fail-closed fallback for custom
    /// implementations that do not index entries per `(slice, subject)`.
    fn invalidate_slice_for_subject(&self, _slice: &SliceId, subject: &str) {
        self.invalidate_subject(subject);
    }
}

#[derive(Debug, Clone, Copy)]
struct CacheEntry {
    allowed: bool,
    expires_at: Instant,
}

#[derive(Default)]
struct CacheState {
    by_slice: HashMap<SliceId, HashMap<String, CacheEntry>>,
    total_entries: usize,
    invalidation_epoch: u64,
}

/// Bounded in-memory TTL cache wrapping a [`SliceAuthorizer`].
///
/// Avoids repeated database round-trips on bursty reconnects or repeated `Subscribe` frames while
/// keeping memory strictly bounded by `max_entries` and supporting immediate `O(1)` slice
/// invalidation on revocation.
pub struct CachedSliceAuthorizer {
    inner: Arc<dyn SliceAuthorizer>,
    ttl: Duration,
    max_entries: usize,
    state: RwLock<CacheState>,
}

impl CachedSliceAuthorizer {
    /// Creates a new [`CachedSliceAuthorizer`].
    ///
    /// If `ttl` is zero or `max_entries == 0`, caching is disabled and calls pass straight through
    /// to `inner`.
    pub fn new(inner: Arc<dyn SliceAuthorizer>, ttl: Duration, max_entries: usize) -> Self {
        Self {
            inner,
            ttl,
            max_entries,
            state: RwLock::new(CacheState::default()),
        }
    }

    /// Removes all cached entries.
    pub fn clear(&self) {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.by_slice.clear();
        state.total_entries = 0;
        state.invalidation_epoch = state.invalidation_epoch.wrapping_add(1);
    }

    /// Returns the current number of entries stored in the cache (including any not-yet-swept
    /// expired entries).
    pub fn len(&self) -> usize {
        let state = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.total_entries
    }

    /// Returns `true` if the cache currently holds no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn insert_if_epoch(&self, subject: &str, slice: &SliceId, allowed: bool, expected_epoch: u64) {
        let now = Instant::now();
        let expires_at = now + self.ttl;
        let entry = CacheEntry {
            allowed,
            expires_at,
        };
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.invalidation_epoch != expected_epoch {
            return;
        }

        // Overwriting an existing entry needs zero key allocations and preserves `total_entries`.
        if let Some(existing) = state
            .by_slice
            .get_mut(slice)
            .and_then(|by_subject| by_subject.get_mut(subject))
        {
            *existing = entry;
            return;
        }

        if state.total_entries >= self.max_entries {
            // 1. Sweep expired entries first.
            let mut new_total = 0usize;
            state.by_slice.retain(|_, by_subject| {
                by_subject.retain(|_, e| now < e.expires_at);
                new_total += by_subject.len();
                !by_subject.is_empty()
            });
            state.total_entries = new_total;

            // 2. If still at capacity, evict `(max_entries / 10).max(1)` earliest-expiring entries
            //    without cloning cached keys.
            if state.total_entries >= self.max_entries {
                let evict_count = (self.max_entries / 10)
                    .max(1)
                    .min(state.total_entries);
                if evict_count > 0 {
                    let mut expiries: Vec<Instant> = Vec::with_capacity(state.total_entries);
                    for by_subject in state.by_slice.values() {
                        for e in by_subject.values() {
                            expiries.push(e.expires_at);
                        }
                    }
                    let split_idx = evict_count - 1;
                    let (before, cutoff_ref, _) = expiries.select_nth_unstable(split_idx);
                    let cutoff = *cutoff_ref;
                    let mut eq_budget =
                        1 + before.iter().filter(|&&exp| exp == cutoff).count();

                    let mut remaining = 0usize;
                    state.by_slice.retain(|_, by_subject| {
                        by_subject.retain(|_, e| {
                            if e.expires_at < cutoff {
                                false
                            } else if e.expires_at == cutoff && eq_budget > 0 {
                                eq_budget -= 1;
                                false
                            } else {
                                true
                            }
                        });
                        remaining += by_subject.len();
                        !by_subject.is_empty()
                    });
                    state.total_entries = remaining;
                }
            }
        }

        let by_subject = match state.by_slice.get_mut(slice) {
            Some(map) => map,
            None => state.by_slice.entry(slice.clone()).or_default(),
        };
        if by_subject.insert(subject.to_string(), entry).is_none() {
            state.total_entries += 1;
        }
    }
}

impl SliceAuthorizer for CachedSliceAuthorizer {
    fn authorize<'a>(
        &'a self,
        subject: &'a str,
        slice: &'a SliceId,
    ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>> {
        if self.ttl.is_zero() || self.max_entries == 0 {
            return self.inner.authorize(subject, slice);
        }

        let epoch = {
            let now = Instant::now();
            let state = self
                .state
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = state
                .by_slice
                .get(slice)
                .and_then(|by_subject| by_subject.get(subject))
            {
                if now < entry.expires_at {
                    return Box::pin(std::future::ready(Ok(entry.allowed)));
                }
            }
            state.invalidation_epoch
        };

        Box::pin(async move {
            let allowed = self.inner.authorize(subject, slice).await?;
            self.insert_if_epoch(subject, slice, allowed, epoch);
            Ok(allowed)
        })
    }

    fn invalidate_slice(&self, slice: &SliceId) {
        {
            let mut state = self
                .state
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.invalidation_epoch = state.invalidation_epoch.wrapping_add(1);
            if let Some(removed) = state.by_slice.remove(slice) {
                state.total_entries = state.total_entries.saturating_sub(removed.len());
            }
        }
        self.inner.invalidate_slice(slice);
    }

    fn invalidate_subject(&self, subject: &str) {
        {
            let mut state = self
                .state
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.invalidation_epoch = state.invalidation_epoch.wrapping_add(1);
            let mut removed = 0usize;
            state.by_slice.retain(|_, by_subject| {
                if by_subject.remove(subject).is_some() {
                    removed += 1;
                }
                !by_subject.is_empty()
            });
            state.total_entries = state.total_entries.saturating_sub(removed);
        }
        self.inner.invalidate_subject(subject);
    }

    fn invalidate_slice_for_subject(&self, slice: &SliceId, subject: &str) {
        {
            let mut state = self
                .state
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.invalidation_epoch = state.invalidation_epoch.wrapping_add(1);
            let mut removed = false;
            let mut empty = false;
            if let Some(by_subject) = state.by_slice.get_mut(slice) {
                removed = by_subject.remove(subject).is_some();
                empty = by_subject.is_empty();
            }
            if removed {
                state.total_entries = state.total_entries.saturating_sub(1);
            }
            if empty {
                state.by_slice.remove(slice);
            }
        }
        self.inner.invalidate_slice_for_subject(slice, subject);
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct JwtClaims {
    sub: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    slices: Vec<String>,
    exp: u64,
}

/// HS256 JWT signer and verifier for WarpSync slice tokens.
#[derive(Clone)]
pub struct Hs256JwtAuth {
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    leeway_secs: u64,
}

impl Hs256JwtAuth {
    /// Creates a new HS256 verifier/signer from a shared secret.
    ///
    /// Defaults to `leeway_secs = 0` so expired tokens are rejected immediately.
    pub fn new(secret: impl AsRef<[u8]>) -> Self {
        let bytes = secret.as_ref();
        Self {
            encoding_key: EncodingKey::from_secret(bytes),
            decoding_key: DecodingKey::from_secret(bytes),
            leeway_secs: 0,
        }
    }

    /// Configures clock-skew leeway (in seconds) used when validating `exp`.
    pub fn with_leeway(mut self, leeway_secs: u64) -> Self {
        self.leeway_secs = leeway_secs;
        self
    }

    /// Signs an HS256 JWT with explicit UNIX-epoch expiry in seconds.
    pub fn sign(
        &self,
        subject: impl Into<String>,
        slices: &[SliceId],
        exp_secs: u64,
    ) -> Result<String, AuthError> {
        let claims = JwtClaims {
            sub: subject.into(),
            slices: slices.iter().map(|s| s.0.clone()).collect(),
            exp: exp_secs,
        };
        jsonwebtoken::encode(&Header::new(Algorithm::HS256), &claims, &self.encoding_key)
            .map_err(|e| AuthError::SigningFailed(e.to_string()))
    }

    /// Signs an HS256 JWT valid for `ttl` from the current wall clock.
    pub fn sign_for_duration(
        &self,
        subject: impl Into<String>,
        slices: &[SliceId],
        ttl: Duration,
    ) -> Result<String, AuthError> {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let exp_secs = now_secs.saturating_add(ttl.as_secs());
        self.sign(subject, slices, exp_secs)
    }

    /// Signs an identity-only HS256 JWT (`{ sub, exp }`, omitting `slices`) valid for `ttl`
    /// from the current wall clock.
    pub fn sign_identity(
        &self,
        subject: impl Into<String>,
        ttl: Duration,
    ) -> Result<String, AuthError> {
        self.sign_for_duration(subject, &[], ttl)
    }
}

impl TokenVerifier for Hs256JwtAuth {
    fn verify(&self, token: &str) -> Result<VerifiedClaims, AuthError> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.validate_exp = true;
        validation.leeway = self.leeway_secs;

        let data = jsonwebtoken::decode::<JwtClaims>(token, &self.decoding_key, &validation)
            .map_err(|err| match err.kind() {
                ErrorKind::ExpiredSignature => AuthError::Expired,
                _ => AuthError::InvalidToken(err.to_string()),
            })?;

        Ok(VerifiedClaims {
            subject: data.claims.sub,
            slices: data.claims.slices.into_iter().map(SliceId::new).collect(),
            expires_at_ms: data.claims.exp.saturating_mul(1000),
        })
    }
}

/// RS256 (RSA PKCS#1 v1.5 + SHA-256) JWT verifier for WarpSync slice tokens.
#[derive(Clone)]
pub struct Rs256JwtAuth {
    decoding_key: DecodingKey,
    leeway_secs: u64,
}

impl Rs256JwtAuth {
    /// Creates an RS256 verifier from an RSA public key in PEM format (SPKI `BEGIN PUBLIC KEY`
    /// or PKCS#1 `BEGIN RSA PUBLIC KEY`).
    ///
    /// Defaults to `leeway_secs = 0` so expired tokens are rejected immediately.
    pub fn from_public_key_pem(pem: &[u8]) -> Result<Self, AuthError> {
        let decoding_key = DecodingKey::from_rsa_pem(pem)
            .map_err(|e| AuthError::InvalidToken(format!("invalid RSA public key PEM: {e}")))?;
        Ok(Self {
            decoding_key,
            leeway_secs: 0,
        })
    }

    /// Configures clock-skew leeway (in seconds) used when validating `exp`.
    pub fn with_leeway_secs(mut self, leeway_secs: u64) -> Self {
        self.leeway_secs = leeway_secs;
        self
    }

    /// Signs an RS256 JWT using an RSA private key in PEM format (PKCS#1 or PKCS#8).
    pub fn sign_with_private_key_pem(
        private_pem: &[u8],
        subject: &str,
        slices: &[SliceId],
        exp_secs: u64,
    ) -> Result<String, AuthError> {
        let encoding_key = EncodingKey::from_rsa_pem(private_pem)
            .map_err(|e| AuthError::SigningFailed(format!("invalid RSA private key PEM: {e}")))?;
        let claims = JwtClaims {
            sub: subject.to_string(),
            slices: slices.iter().map(|s| s.0.clone()).collect(),
            exp: exp_secs,
        };
        jsonwebtoken::encode(&Header::new(Algorithm::RS256), &claims, &encoding_key)
            .map_err(|e| AuthError::SigningFailed(e.to_string()))
    }

    /// Signs an identity-only RS256 JWT (`{ sub, exp }`, omitting `slices`) using an RSA
    /// private key in PEM format (PKCS#1 or PKCS#8).
    pub fn sign_identity_with_private_key_pem(
        private_pem: &[u8],
        subject: &str,
        exp_secs: u64,
    ) -> Result<String, AuthError> {
        Self::sign_with_private_key_pem(private_pem, subject, &[], exp_secs)
    }
}

impl TokenVerifier for Rs256JwtAuth {
    fn verify(&self, token: &str) -> Result<VerifiedClaims, AuthError> {
        let mut validation = Validation::new(Algorithm::RS256);
        validation.validate_exp = true;
        validation.leeway = self.leeway_secs;

        let data = jsonwebtoken::decode::<JwtClaims>(token, &self.decoding_key, &validation)
            .map_err(|err| match err.kind() {
                ErrorKind::ExpiredSignature => AuthError::Expired,
                _ => AuthError::InvalidToken(err.to_string()),
            })?;

        Ok(VerifiedClaims {
            subject: data.claims.sub,
            slices: data.claims.slices.into_iter().map(SliceId::new).collect(),
            expires_at_ms: data.claims.exp.saturating_mul(1000),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct CountingAuthorizer {
        calls: AtomicUsize,
        allow: AtomicBool,
    }

    impl CountingAuthorizer {
        fn new(allow: bool) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                allow: AtomicBool::new(allow),
            }
        }
    }

    impl SliceAuthorizer for CountingAuthorizer {
        fn authorize<'a>(
            &'a self,
            _subject: &'a str,
            _slice: &'a SliceId,
        ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let allowed = self.allow.load(Ordering::SeqCst);
            Box::pin(async move { Ok(allowed) })
        }
    }

    fn generate_rsa_keypair_pem() -> (Vec<u8>, Vec<u8>) {
        use std::io::Write;
        use std::process::{Command, Stdio};

        let gen = Command::new("openssl")
            .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"])
            .output()
            .expect("openssl genpkey must be available");
        assert!(
            gen.status.success(),
            "openssl genpkey failed: {}",
            String::from_utf8_lossy(&gen.stderr)
        );
        let priv_pem = gen.stdout;

        let mut pub_cmd = Command::new("openssl")
            .args(["pkey", "-pubout"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn openssl pkey -pubout");
        pub_cmd
            .stdin
            .as_mut()
            .unwrap()
            .write_all(&priv_pem)
            .unwrap();
        let pub_out = pub_cmd.wait_with_output().unwrap();
        assert!(
            pub_out.status.success(),
            "openssl pkey -pubout failed: {}",
            String::from_utf8_lossy(&pub_out.stderr)
        );
        (priv_pem, pub_out.stdout)
    }

    #[test]
    fn hs256_roundtrip_and_rejections() {
        let auth = Hs256JwtAuth::new("super-secret-key");
        let slices = vec![SliceId::new("workspace:ws1"), SliceId::new("user:u1")];

        let token = auth
            .sign_for_duration("user-1", &slices, Duration::from_secs(300))
            .unwrap();
        let claims = auth.verify(&token).unwrap();
        assert_eq!(claims.subject, "user-1");
        assert_eq!(claims.slices, slices);
        assert!(claims.expires_at_ms > 0);

        // Wrong secret rejected.
        let other = Hs256JwtAuth::new("wrong-secret");
        assert!(matches!(other.verify(&token), Err(AuthError::InvalidToken(_))));

        // Expired token rejected immediately.
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let expired = auth
            .sign("user-1", &slices, now_secs.saturating_sub(5))
            .unwrap();
        assert_eq!(auth.verify(&expired), Err(AuthError::Expired));
    }

    #[test]
    fn rs256_roundtrip_expiry_and_wrong_key_rejection() {
        let (priv_a, pub_a) = generate_rsa_keypair_pem();
        let (_priv_b, pub_b) = generate_rsa_keypair_pem();

        let verifier_a = Rs256JwtAuth::from_public_key_pem(&pub_a).unwrap();
        let verifier_b = Rs256JwtAuth::from_public_key_pem(&pub_b).unwrap();

        let slices = vec![SliceId::new("workspace:ws-rs"), SliceId::new("user:u-rs")];
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // Valid token round-trips.
        let token = Rs256JwtAuth::sign_with_private_key_pem(
            &priv_a,
            "user-rs",
            &slices,
            now_secs + 300,
        )
        .unwrap();
        let claims = verifier_a.verify(&token).unwrap();
        assert_eq!(claims.subject, "user-rs");
        assert_eq!(claims.slices, slices);
        assert_eq!(claims.expires_at_ms, (now_secs + 300) * 1000);

        // Wrong public key rejected.
        assert!(matches!(
            verifier_b.verify(&token),
            Err(AuthError::InvalidToken(_))
        ));

        // Expired token rejected with default leeway = 0.
        let expired = Rs256JwtAuth::sign_with_private_key_pem(
            &priv_a,
            "user-rs",
            &slices,
            now_secs.saturating_sub(5),
        )
        .unwrap();
        assert_eq!(verifier_a.verify(&expired), Err(AuthError::Expired));

        // Configurable leeway accepts slightly expired token.
        let lenient = verifier_a.clone().with_leeway_secs(30);
        assert!(lenient.verify(&expired).is_ok());

        // Invalid public key PEM fails cleanly.
        assert!(matches!(
            Rs256JwtAuth::from_public_key_pem(b"not-a-pem"),
            Err(AuthError::InvalidToken(_))
        ));
    }

    #[test]
    fn identity_only_jwts_omit_slices_and_decode_empty() {
        let hs = Hs256JwtAuth::new("identity-secret");
        let hs_tok = hs
            .sign_identity("alice", Duration::from_secs(300))
            .unwrap();
        let hs_claims = hs.verify(&hs_tok).unwrap();
        assert_eq!(hs_claims.subject, "alice");
        assert!(hs_claims.slices.is_empty());
        assert!(hs_claims.expires_at_ms > 0);

        // Verify the serialized payload omits the "slices" field.
        let parts: Vec<&str> = hs_tok.split('.').collect();
        assert_eq!(parts.len(), 3);
        let payload_json = serde_json::to_string(&JwtClaims {
            sub: "alice".into(),
            slices: vec![],
            exp: 123,
        })
        .unwrap();
        assert!(
            !payload_json.contains("slices"),
            "identity-only JWT payload should omit slices: {payload_json}"
        );

        // Also verify RS256 identity-only JWT roundtrip.
        let (priv_pem, pub_pem) = generate_rsa_keypair_pem();
        let rs = Rs256JwtAuth::from_public_key_pem(&pub_pem).unwrap();
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let rs_tok =
            Rs256JwtAuth::sign_identity_with_private_key_pem(&priv_pem, "bob", now_secs + 300)
                .unwrap();
        let rs_claims = rs.verify(&rs_tok).unwrap();
        assert_eq!(rs_claims.subject, "bob");
        assert!(rs_claims.slices.is_empty());
        assert_eq!(rs_claims.expires_at_ms, (now_secs + 300) * 1000);
    }

    fn assert_cache_len_exact(cache: &CachedSliceAuthorizer, expected: usize) {
        let state = cache.state.read().unwrap();
        let actual: usize = state.by_slice.values().map(HashMap::len).sum();
        assert_eq!(state.total_entries, actual, "total_entries drifted from actual count");
        assert_eq!(cache.len(), expected, "cache.len() mismatch");
        assert!(
            state.by_slice.values().all(|m| !m.is_empty()),
            "empty inner subject map left behind in by_slice"
        );
    }

    #[tokio::test]
    async fn cached_authorizer_hits_expires_invalidates_and_bounds_size() {
        let inner = Arc::new(CountingAuthorizer::new(true));
        let cache = CachedSliceAuthorizer::new(inner.clone(), Duration::from_secs(60), 10);
        let ws1 = SliceId::new("workspace:ws1");
        let ws2 = SliceId::new("workspace:ws2");

        // 1. Cache hit avoids calling inner twice.
        assert!(cache.authorize("alice", &ws1).await.unwrap());
        assert!(cache.authorize("alice", &ws1).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 1);
        assert_cache_len_exact(&cache, 1);

        // Overwrite of existing entry keeps len exact.
        let epoch = cache.state.read().unwrap().invalidation_epoch;
        cache.insert_if_epoch("alice", &ws1, true, epoch);
        assert_cache_len_exact(&cache, 1);

        // Different slice queries inner once.
        assert!(cache.authorize("alice", &ws2).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 2);
        assert_cache_len_exact(&cache, 2);

        // 2. invalidate_slice forces immediate re-query only for that slice.
        assert!(cache.authorize("bob", &ws1).await.unwrap());
        assert_cache_len_exact(&cache, 3);
        inner.allow.store(false, Ordering::SeqCst);
        cache.invalidate_slice(&ws1);
        assert_cache_len_exact(&cache, 1);
        // Invalidating an absent slice is a no-op.
        cache.invalidate_slice(&ws1);
        assert_cache_len_exact(&cache, 1);
        // ws2 still cached as true.
        assert!(cache.authorize("alice", &ws2).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 3);
        // ws1 re-queries inner and observes updated false result.
        assert!(!cache.authorize("alice", &ws1).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 4);
        assert_cache_len_exact(&cache, 2);

        // 3. invalidate_subject forces re-query only for that subject.
        assert!(!cache.authorize("bob", &ws1).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 5);
        assert_cache_len_exact(&cache, 3);
        cache.invalidate_subject("alice");
        assert_cache_len_exact(&cache, 1);
        // Invalidating an absent subject is a no-op.
        cache.invalidate_subject("nobody");
        assert_cache_len_exact(&cache, 1);
        assert!(!cache.authorize("bob", &ws1).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 5);
        assert!(!cache.authorize("alice", &ws1).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 6);
        assert_cache_len_exact(&cache, 2);

        // 4. clear empties cache.
        cache.clear();
        assert!(cache.is_empty());
        assert_cache_len_exact(&cache, 0);

        // 5. TTL expiry re-queries inner and overwrites in place with exact len.
        let short_inner = Arc::new(CountingAuthorizer::new(true));
        let short_cache =
            CachedSliceAuthorizer::new(short_inner.clone(), Duration::from_millis(25), 10);
        assert!(short_cache.authorize("alice", &ws1).await.unwrap());
        assert_eq!(short_inner.calls.load(Ordering::SeqCst), 1);
        assert_cache_len_exact(&short_cache, 1);
        tokio::time::sleep(Duration::from_millis(40)).await;
        short_inner.allow.store(false, Ordering::SeqCst);
        assert!(!short_cache.authorize("alice", &ws1).await.unwrap());
        assert_eq!(short_inner.calls.load(Ordering::SeqCst), 2);
        assert_cache_len_exact(&short_cache, 1);

        // 6. max_entries bound is strictly respected and len stays exact across eviction
        //    (both single-entry eviction at max_entries=10 and multi-entry eviction at 20).
        let bounded_inner = Arc::new(CountingAuthorizer::new(true));
        let bounded_cache =
            CachedSliceAuthorizer::new(bounded_inner.clone(), Duration::from_secs(60), 10);
        for i in 0..25 {
            let s = SliceId::new(format!("workspace:w{i}"));
            assert!(bounded_cache.authorize("alice", &s).await.unwrap());
            let expected_len = if i < 10 { i + 1 } else { 10 };
            assert_cache_len_exact(&bounded_cache, expected_len);
            assert!(
                bounded_cache.len() <= 10,
                "cache len {} exceeded max_entries 10",
                bounded_cache.len()
            );
        }

        let multi_evict =
            CachedSliceAuthorizer::new(bounded_inner.clone(), Duration::from_secs(60), 20);
        for i in 0..20 {
            let s = SliceId::new(format!("workspace:m{i}"));
            assert!(multi_evict.authorize("alice", &s).await.unwrap());
        }
        assert_cache_len_exact(&multi_evict, 20);
        // 21st distinct insert evicts (20 / 10) = 2 earliest entries and inserts 1 -> len == 19.
        let s20 = SliceId::new("workspace:m20");
        assert!(multi_evict.authorize("alice", &s20).await.unwrap());
        assert_cache_len_exact(&multi_evict, 19);

        // 7. Zero TTL or zero max_entries bypasses cache completely.
        let bypass_inner = Arc::new(CountingAuthorizer::new(true));
        let zero_ttl = CachedSliceAuthorizer::new(bypass_inner.clone(), Duration::ZERO, 100);
        assert!(zero_ttl.authorize("alice", &ws1).await.unwrap());
        assert!(zero_ttl.authorize("alice", &ws1).await.unwrap());
        assert_eq!(bypass_inner.calls.load(Ordering::SeqCst), 2);
        assert!(zero_ttl.is_empty());

        let zero_cap =
            CachedSliceAuthorizer::new(bypass_inner.clone(), Duration::from_secs(60), 0);
        assert!(zero_cap.authorize("alice", &ws1).await.unwrap());
        assert!(zero_cap.authorize("alice", &ws1).await.unwrap());
        assert_eq!(bypass_inner.calls.load(Ordering::SeqCst), 4);
        assert!(zero_cap.is_empty());
    }

    #[tokio::test]
    async fn cached_authorizer_does_not_cache_stale_true_across_inflight_invalidation() {
        struct DelayedAuthorizer {
            allow: AtomicBool,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            delay_first: AtomicBool,
        }

        impl SliceAuthorizer for DelayedAuthorizer {
            fn authorize<'a>(
                &'a self,
                _subject: &'a str,
                _slice: &'a SliceId,
            ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>> {
                Box::pin(async move {
                    let decision = self.allow.load(Ordering::SeqCst);
                    if self.delay_first.swap(false, Ordering::SeqCst) {
                        self.entered.notify_one();
                        self.release.notified().await;
                    }
                    Ok(decision)
                })
            }
        }

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let inner = Arc::new(DelayedAuthorizer {
            allow: AtomicBool::new(true),
            entered: entered.clone(),
            release: release.clone(),
            delay_first: AtomicBool::new(true),
        });
        let cache = Arc::new(CachedSliceAuthorizer::new(
            inner.clone(),
            Duration::from_secs(60),
            100,
        ));
        let ws1 = SliceId::new("workspace:ws1");

        // Start an authorization check that observes `allow = true` before revocation.
        let cache_clone = cache.clone();
        let ws1_clone = ws1.clone();
        let inflight = tokio::spawn(async move { cache_clone.authorize("alice", &ws1_clone).await });

        entered.notified().await;

        // Revoke access and invalidate the slice while the first check is in flight.
        inner.allow.store(false, Ordering::SeqCst);
        cache.invalidate_slice(&ws1);

        // Let the in-flight check finish.
        release.notify_one();
        let _ = inflight.await.unwrap().unwrap();

        // A subsequent check MUST observe the revocation (`false`), NOT a stale cached `true`.
        assert!(
            !cache.authorize("alice", &ws1).await.unwrap(),
            "stale `true` from in-flight authorize was written into cache after invalidate_slice"
        );
    }

    #[tokio::test]
    async fn cached_authorizer_invalidate_slice_for_subject_evicts_exact_entry_only() {
        let inner = Arc::new(CountingAuthorizer::new(true));
        let cache = CachedSliceAuthorizer::new(inner.clone(), Duration::from_secs(60), 100);
        let ws1 = SliceId::new("workspace:ws1");
        let ws2 = SliceId::new("workspace:ws2");

        // Warm cache for (alice, ws1), (alice, ws2), and (bob, ws1).
        assert!(cache.authorize("alice", &ws1).await.unwrap());
        assert!(cache.authorize("alice", &ws2).await.unwrap());
        assert!(cache.authorize("bob", &ws1).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 3);
        assert_cache_len_exact(&cache, 3);

        // Flip backing store to false and invalidate ONLY (ws1, alice).
        inner.allow.store(false, Ordering::SeqCst);
        cache.invalidate_slice_for_subject(&ws1, "alice");
        assert_cache_len_exact(&cache, 2);

        // Teammate (bob, ws1) and alice's other slice (alice, ws2) stay warm (0 extra DB calls).
        assert!(cache.authorize("bob", &ws1).await.unwrap());
        assert!(cache.authorize("alice", &ws2).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 3);

        // (alice, ws1) re-queries inner and observes the new `false` decision.
        assert!(!cache.authorize("alice", &ws1).await.unwrap());
        assert_eq!(inner.calls.load(Ordering::SeqCst), 4);
        assert_cache_len_exact(&cache, 3);

        // Removing the last entry for ws2 also prunes the empty inner subject map.
        cache.invalidate_slice_for_subject(&ws2, "alice");
        assert_cache_len_exact(&cache, 2);
        assert!(!cache.state.read().unwrap().by_slice.contains_key(&ws2));

        // Invalidating an absent pair is a safe no-op.
        cache.invalidate_slice_for_subject(&ws2, "nobody");
        assert_cache_len_exact(&cache, 2);
    }

    #[test]
    fn default_invalidate_slice_for_subject_falls_back_to_invalidate_subject() {
        struct SubjectTrackingAuthorizer {
            invalidated_subjects: std::sync::Mutex<Vec<String>>,
        }

        impl SliceAuthorizer for SubjectTrackingAuthorizer {
            fn authorize<'a>(
                &'a self,
                _subject: &'a str,
                _slice: &'a SliceId,
            ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>> {
                Box::pin(std::future::ready(Ok(true)))
            }

            fn invalidate_subject(&self, subject: &str) {
                self.invalidated_subjects
                    .lock()
                    .unwrap()
                    .push(subject.to_string());
            }
        }

        let auth = SubjectTrackingAuthorizer {
            invalidated_subjects: std::sync::Mutex::new(Vec::new()),
        };
        auth.invalidate_slice_for_subject(&SliceId::new("workspace:w1"), "alice");
        assert_eq!(
            *auth.invalidated_subjects.lock().unwrap(),
            vec!["alice".to_string()]
        );
    }
}
