//! TLS between keys: a node is its Ed25519 key, there are no certificates and nobody to ask about them (RFC 7250).
use anyhow::Result;
use ed25519_dalek::SigningKey;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{ring, verify_tls13_signature_with_raw_key, CryptoProvider};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, Error, SignatureScheme};
use std::sync::Arc;

pub type Id = [u8; 32];
/// Changes only with a protocol that old nodes cannot speak.
const ALPN: &[u8] = b"bdx1";
const SPKI: [u8; 12] = [0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00];
const PKCS8: [u8; 16] = [0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20];

fn id_of(spki: &[u8]) -> Option<Id> { spki.strip_prefix(&SPKI)?.try_into().ok() }

/// Whose connection this is.
pub fn peer_id(c: &quinn::Connection) -> Option<Id> {
    let certs = c.peer_identity()?.downcast::<Vec<CertificateDer<'static>>>().ok()?;
    id_of(certs.first()?)
}

#[derive(Debug)]
struct AnyKey(Arc<CryptoProvider>);

impl AnyKey {
    fn check(&self, key: &CertificateDer) -> Result<(), Error> { id_of(key).map(|_| ()).ok_or(Error::General("not an Ed25519 key".into())) }
    fn signed(&self, m: &[u8], key: &CertificateDer, s: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature_with_raw_key(m, &SubjectPublicKeyInfoDer::from(key.as_ref()), s, &self.0.signature_verification_algorithms)
    }
}

impl ServerCertVerifier for AnyKey {
    fn verify_server_cert(&self, key: &CertificateDer, _: &[CertificateDer], _: &ServerName, _: &[u8], _: UnixTime) -> Result<ServerCertVerified, Error> { self.check(key).map(|_| ServerCertVerified::assertion()) }
    fn verify_tls12_signature(&self, _: &[u8], _: &CertificateDer, _: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> { Err(Error::General("TLS 1.3 only".into())) }
    fn verify_tls13_signature(&self, m: &[u8], key: &CertificateDer, s: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> { self.signed(m, key, s) }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> { vec![SignatureScheme::ED25519] }
    fn requires_raw_public_keys(&self) -> bool { true }
}

impl ClientCertVerifier for AnyKey {
    fn root_hint_subjects(&self) -> &[DistinguishedName] { &[] }
    fn verify_client_cert(&self, key: &CertificateDer, _: &[CertificateDer], _: UnixTime) -> Result<ClientCertVerified, Error> { self.check(key).map(|_| ClientCertVerified::assertion()) }
    fn verify_tls12_signature(&self, _: &[u8], _: &CertificateDer, _: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> { Err(Error::General("TLS 1.3 only".into())) }
    fn verify_tls13_signature(&self, m: &[u8], key: &CertificateDer, s: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> { self.signed(m, key, s) }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> { vec![SignatureScheme::ED25519] }
    fn requires_raw_public_keys(&self) -> bool { true }
}

pub fn configs(key: &SigningKey) -> Result<(quinn::ServerConfig, quinn::ClientConfig)> {
    #[allow(deprecated)] // ring everywhere: it builds on Windows without extra tools
    let provider = Arc::new(ring::default_provider());
    let secret = ring::sign::any_eddsa_type(&PrivatePkcs8KeyDer::from([&PKCS8[..], key.as_bytes()].concat()))?;
    let public = CertificateDer::from([&SPKI[..], key.verifying_key().as_bytes()].concat());
    let me = Arc::new(rustls::sign::CertifiedKey::new(vec![public], secret));
    let check = Arc::new(AnyKey(provider.clone()));
    let mut server = rustls::ServerConfig::builder_with_provider(provider.clone()).with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(check.clone()).with_cert_resolver(Arc::new(rustls::server::AlwaysResolvesServerRawPublicKeys::new(me.clone())));
    server.alpn_protocols = vec![ALPN.to_vec()];
    let mut client = rustls::ClientConfig::builder_with_provider(provider).with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous().with_custom_certificate_verifier(check).with_client_cert_resolver(Arc::new(rustls::client::AlwaysResolvesClientRawPublicKeys::new(me)));
    client.alpn_protocols = vec![ALPN.to_vec()];
    // a ticket would let a connection come back without the other side showing its key
    client.resumption = rustls::client::Resumption::disabled();
    Ok((quinn::ServerConfig::with_crypto(Arc::new(quinn::crypto::rustls::QuicServerConfig::try_from(server)?)), quinn::ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(client)?))))
}
