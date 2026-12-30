//! What differs between systems: reading a file at a place, holes in files, where the home folder is, talking to mpv.
use std::fs::File;
use std::io;
use std::path::PathBuf;

/// Reads and writes at a place, whatever other threads do with the same file.
pub trait At {
    fn read_exact_at(&self, b: &mut [u8], at: u64) -> io::Result<()>;
    fn write_all_at(&self, b: &[u8], at: u64) -> io::Result<()>;
}

#[cfg(unix)]
impl At for File {
    fn read_exact_at(&self, b: &mut [u8], at: u64) -> io::Result<()> { std::os::unix::fs::FileExt::read_exact_at(self, b, at) }
    fn write_all_at(&self, b: &[u8], at: u64) -> io::Result<()> { std::os::unix::fs::FileExt::write_all_at(self, b, at) }
}

#[cfg(windows)]
impl At for File {
    fn read_exact_at(&self, mut b: &mut [u8], mut at: u64) -> io::Result<()> {
        while !b.is_empty() {
            match std::os::windows::fs::FileExt::seek_read(self, b, at) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => { b = &mut b[n..]; at += n as u64; }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    fn write_all_at(&self, mut b: &[u8], mut at: u64) -> io::Result<()> {
        while !b.is_empty() {
            match std::os::windows::fs::FileExt::seek_write(self, b, at) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => { b = &b[n..]; at += n as u64; }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Opens a file of the cache, made if there is none: it takes only as much disk as was written to it.
pub fn sparse(p: &std::path::Path) -> io::Result<File> {
    let f = File::options().read(true).write(true).create(true).truncate(false).open(p)?;
    // without this a block written near the end of a large file would fill all before it with zeros
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::{Ioctl::FSCTL_SET_SPARSE, IO::DeviceIoControl};
        let mut n = 0;
        DeviceIoControl(std::os::windows::io::AsRawHandle::as_raw_handle(&f) as _, FSCTL_SET_SPARSE, std::ptr::null(), 0, std::ptr::null_mut(), 0, &mut n, std::ptr::null_mut());
    }
    Ok(f)
}

/// Gives the disk space of a range back; the file keeps its length. On macOS the space stays taken.
pub(crate) fn punch(f: &File, a: u64, b: u64) {
    #[cfg(target_os = "linux")]
    unsafe { libc::fallocate64(std::os::fd::AsRawFd::as_raw_fd(f), libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE, a as i64, (b - a) as i64); }
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::{Ioctl::{FILE_ZERO_DATA_INFORMATION, FSCTL_SET_ZERO_DATA}, IO::DeviceIoControl};
        let z = FILE_ZERO_DATA_INFORMATION { FileOffset: a as i64, BeyondFinalZero: b as i64 };
        let mut n = 0;
        DeviceIoControl(std::os::windows::io::AsRawHandle::as_raw_handle(f) as _, FSCTL_SET_ZERO_DATA, &z as *const _ as _, std::mem::size_of_val(&z) as u32, std::ptr::null_mut(), 0, &mut n, std::ptr::null_mut());
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    let _ = (f, a, b);
}

/// The user's home folder; the current one if nobody says.
pub fn home() -> PathBuf { std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }).map_or_else(|| ".".into(), PathBuf::from) }

/// How much of the disk a file takes: less than its length when it has holes.
pub fn taken(_p: &std::path::Path, m: &std::fs::Metadata) -> u64 {
    #[cfg(unix)]
    { std::os::unix::fs::MetadataExt::blocks(m) * 512 }
    #[cfg(windows)]
    {
        let p: Vec<u16> = std::os::windows::ffi::OsStrExt::encode_wide(_p.as_os_str()).chain([0]).collect();
        let mut high = 0;
        let low = unsafe { windows_sys::Win32::Storage::FileSystem::GetCompressedFileSizeW(p.as_ptr(), &mut high) };
        // this value of the low half may also be an error
        if low == u32::MAX { m.len() } else { (high as u64) << 32 | low as u64 }
    }
}

/// Free bytes of the file system that holds a folder.
pub fn free(dir: &std::path::Path) -> Option<u64> {
    #[cfg(unix)]
    {
        let p = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(dir.as_os_str())).ok()?;
        let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
        // the width of these fields differs between systems
        #[allow(clippy::unnecessary_cast)]
        (unsafe { libc::statvfs(p.as_ptr(), &mut s) } == 0).then(|| s.f_bavail as u64 * s.f_frsize as u64)
    }
    #[cfg(windows)]
    {
        let p: Vec<u16> = std::os::windows::ffi::OsStrExt::encode_wide(dir.as_os_str()).chain([0]).collect();
        let mut n = 0;
        (unsafe { windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(p.as_ptr(), &mut n, std::ptr::null_mut(), std::ptr::null_mut()) } != 0).then_some(n)
    }
}

/// Where mpv is to listen for commands: a socket, on Windows a named pipe. name: letters, digits and dashes.
pub fn ipc_path(name: &str) -> String {
    if cfg!(windows) { return format!(r"\\.\pipe\{name}"); }
    format!("{}/{name}.sock", std::env::var("XDG_RUNTIME_DIR").unwrap_or_else(|_| "/tmp".into()))
}

/// Both ends of a connection there.
pub type Ipc = (Box<dyn io::Read + Send>, Box<dyn io::Write + Send>);

#[cfg(unix)]
pub fn ipc(path: &str) -> io::Result<Ipc> { let s = std::os::unix::net::UnixStream::connect(path)?; Ok((Box::new(s.try_clone()?), Box::new(s))) }

/// A plain handle of a pipe cannot be written to while someone waits to read from it, so a thread carries the bytes.
#[cfg(windows)]
pub fn ipc(path: &str) -> io::Result<Ipc> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    struct Rd(std::sync::mpsc::Receiver<Vec<u8>>, Vec<u8>);
    impl io::Read for Rd {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            if self.1.is_empty() { match self.0.recv() { Ok(v) => self.1 = v, Err(_) => return Ok(0) } }
            let n = b.len().min(self.1.len());
            b[..n].copy_from_slice(&self.1[..n]);
            self.1.drain(..n);
            Ok(n)
        }
    }
    struct Wr(tokio::sync::mpsc::UnboundedSender<Vec<u8>>);
    impl io::Write for Wr {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> { self.0.send(b.to_vec()).map(|_| b.len()).map_err(|_| io::ErrorKind::BrokenPipe.into()) }
        fn flush(&mut self) -> io::Result<()> { Ok(()) }
    }
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let pipe = { let _in = rt.enter(); tokio::net::windows::named_pipe::ClientOptions::new().open(path)? };
    let (out, got) = std::sync::mpsc::channel();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    std::thread::spawn(move || rt.block_on(async move {
        let (mut r, mut w) = tokio::io::split(pipe);
        let mut b = vec![0; 16384];
        loop {
            tokio::select! {
                n = r.read(&mut b) => match n { Ok(n) if n > 0 => if out.send(b[..n].to_vec()).is_err() { return }, _ => return },
                v = rx.recv() => match v { Some(v) => if w.write_all(&v).await.is_err() { return }, None => return },
            }
        }
    }));
    Ok((Box::new(Rd(got, vec![])), Box::new(Wr(tx))))
}

/// Lets several sockets have one port: TCP goes out from the port of uTP, see session.rs.
pub(crate) fn share_port(s: &tokio::net::TcpSocket) -> io::Result<()> {
    s.set_reuseaddr(true)?;
    // on Windows the first is enough
    #[cfg(unix)]
    s.set_reuseport(true)?;
    Ok(())
}

/// Windows tells a UDP socket that an earlier packet has reached nobody, as an error of the next read: not of interest.
pub(crate) fn no_resets(_s: &socket2::Socket) {
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::Networking::WinSock::{WSAIoctl, SIO_UDP_CONNRESET};
        let (off, mut n) = (0u32, 0u32);
        WSAIoctl(std::os::windows::io::AsRawSocket::as_raw_socket(_s) as _, SIO_UDP_CONNRESET, &off as *const _ as _, 4, std::ptr::null_mut(), 0, &mut n, std::ptr::null_mut(), None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_and_holes() {
        let p = std::env::temp_dir().join(format!("bdx-os-{}", std::process::id()));
        let f = sparse(&p).unwrap();
        f.write_all_at(&[7; 300_000], 50 << 20).unwrap();
        f.write_all_at(b"start", 0).unwrap();
        punch(&f, 50 << 20, (50 << 20) + 200_000);
        let mut b = [1; 5];
        f.read_exact_at(&mut b, 0).unwrap();
        assert_eq!(&b, b"start");
        f.read_exact_at(&mut b, (50 << 20) + 299_995).unwrap();
        assert_eq!(b, [7; 5]);
        if cfg!(any(target_os = "linux", windows)) { f.read_exact_at(&mut b, (50 << 20) + 100_000).unwrap(); assert_eq!(b, [0; 5]); }
        assert!(f.read_exact_at(&mut b, (50 << 20) + 299_998).is_err());
        let m = f.metadata().unwrap();
        assert_eq!(m.len(), (50 << 20) + 300_000);
        assert!(free(&std::env::temp_dir()).unwrap() > 0);
        if cfg!(any(target_os = "linux", windows)) { assert!(taken(&p, &m) < 10 << 20); }
        drop(f);
        std::fs::remove_file(p).unwrap();
    }
}
