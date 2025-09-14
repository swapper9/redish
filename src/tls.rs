// use rustls::{Certificate, PrivateKey, ServerConfig};
// use rustls_pemfile::{certs, pkcs8_private_keys};
// use std::fs::File;
// use std::io::BufReader;
// use std::sync::Arc;
// use rustls::pki_types::pem::SectionKind::PrivateKey;
// use tokio_rustls::TlsAcceptor;
//
// pub fn load_tls_config(cert_path: &str, key_path: &str) -> Result<TlsAcceptor, Box<dyn std::error::Error>> {
//     let cert_file = File::open(cert_path)?;
//     let mut cert_reader = BufReader::new(cert_file);
//     let cert_chain = certs(&mut cert_reader)?
//         .into_iter()
//         .map(Certificate)
//         .collect();
//
//     let key_file = File::open(key_path)?;
//     let mut key_reader = BufReader::new(key_file);
//     let mut keys = pkcs8_private_keys(&mut key_reader)?;
//
//     if keys.is_empty() {
//         return Err("No private keys found".into());
//     }
//
//     let key = PrivateKey(keys.remove(0));
//
//     let config = ServerConfig::builder()
//         .with_safe_defaults()
//         .with_no_client_auth()
//         .with_single_cert(cert_chain, key)?;
//
//     Ok(TlsAcceptor::from(Arc::new(config)))
// }
