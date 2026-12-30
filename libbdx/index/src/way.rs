//! How packets may leave this computer: from one address, through one network interface, or through a proxy.
//! What cannot leave that way does not leave at all.
use std::net::IpAddr;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Way {
    /// The address of our own that everything is sent from: that of a VPN, for example.
    pub ip: Option<IpAddr>,
    /// The name of the interface: only Linux and Android.
    pub device: Option<String>,
    /// socks5h://[user:password@]host:port or http://host:port. The network of nodes does not pass through it, only reading of copies.
    pub proxy: Option<String>,
}

impl Way {
    pub fn free(&self) -> bool { *self == Way::default() }
    pub fn check(&self) -> Result<(), &'static str> {
        if self.device.is_some() && !cfg!(any(target_os = "linux", target_os = "android")) { return Err("an interface cannot be named on this system: give its address"); }
        if self.device.as_ref().is_some_and(|d| d.is_empty() || d.len() > 15 || d.contains('\0')) { return Err("a bad name of an interface"); }
        // socks5:// would ask the system for addresses, past the proxy
        if self.proxy.as_ref().is_some_and(|p| !["socks5h://", "http://", "https://"].iter().any(|s| p.starts_with(s))) { return Err("a proxy is socks5h://, http:// or https://"); }
        Ok(())
    }
}
