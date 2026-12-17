//! Lock-free shared-memory posted-price board (`mmap` + seqlock).
//!
//! Layout is little-endian, `#[repr(C)]`, zero implicit padding, and matches
//! `scripts/batch_corunner/price_board.py` byte-for-byte:
//! - [`PriceBoardHeader`]: 64 bytes
//! - [`DomainPriceSlot`]: 64 bytes × [`MAX_DOMAINS`] (64)
//! - Total size: 4160 bytes.

use anyhow::{Context, Result, bail};
use parking_lot::Mutex;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering, fence};

pub const PRICE_BOARD_MAGIC: u64 = u64::from_le_bytes(*b"ILUVPRCE");
pub const PRICE_BOARD_VERSION: u32 = 1;
pub const MAX_DOMAINS: usize = 64;
pub const DEFAULT_PRICE_BOARD_REFRESH_MS: u64 = 25;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PriceBoardHeader {
    pub magic: u64,
    pub version: u32,
    pub num_domains: u32,
    pub seq: u64,
    pub updated_ns: u64,
    pub reserved: [u64; 4],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct DomainPriceSlot {
    pub domain_id: u32,
    pub cores: u32,
    pub cpu_mask_lo: u64,
    pub cpu_mask_hi: u64,
    pub effective_rho: f64,
    pub active_weight: f64,
    pub sigma_d: f64,
    pub p_d: f64,
    pub speed_slowdown: f64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PriceBoardLayout {
    pub header: PriceBoardHeader,
    pub domains: [DomainPriceSlot; MAX_DOMAINS],
}

const _: () = assert!(std::mem::size_of::<PriceBoardHeader>() == 64);
const _: () = assert!(std::mem::size_of::<DomainPriceSlot>() == 64);
const _: () = assert!(std::mem::size_of::<PriceBoardLayout>() == 64 + 64 * MAX_DOMAINS);

pub fn monotonic_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `ts` is a valid writable `timespec` for `CLOCK_MONOTONIC`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    if rc != 0 {
        return 0;
    }
    (ts.tv_sec.max(0) as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(ts.tv_nsec.max(0) as u64)
}

pub fn cpus_to_mask(cpus: &[u32]) -> (u64, u64) {
    let mut lo = 0u64;
    let mut hi = 0u64;
    for &cpu in cpus {
        if cpu < 64 {
            lo |= 1u64 << cpu;
        } else if cpu < 128 {
            hi |= 1u64 << (cpu - 64);
        }
    }
    (lo, hi)
}

/// Multi-thread-safe writer for the shared-memory posted-price board.
pub struct PriceBoardWriter {
    ptr: NonNull<PriceBoardLayout>,
    seq_guard: Mutex<u64>,
}

// SAFETY: Concurrent writes are serialized by `seq_guard`; `ptr` stays valid
// until `Drop` calls `munmap`.
unsafe impl Send for PriceBoardWriter {}
unsafe impl Sync for PriceBoardWriter {}

impl PriceBoardWriter {
    pub fn create<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path_ref = path.as_ref();
        let c_path = CString::new(path_ref.as_os_str().as_bytes())
            .with_context(|| format!("invalid price board path: {}", path_ref.display()))?;
        let total_size = std::mem::size_of::<PriceBoardLayout>();

        // SAFETY: Standard POSIX open/fchmod/ftruncate/mmap sequence; fd is closed before return.
        unsafe {
            let fd = libc::open(
                c_path.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
                0o644,
            );
            if fd < 0 {
                return Err(std::io::Error::last_os_error())
                    .with_context(|| format!("failed to open price board {}", path_ref.display()));
            }
            if libc::fchmod(fd, 0o644) != 0 {
                let err = std::io::Error::last_os_error();
                libc::close(fd);
                return Err(err).context("failed to chmod price board");
            }
            if libc::ftruncate(fd, total_size as libc::off_t) != 0 {
                let err = std::io::Error::last_os_error();
                libc::close(fd);
                return Err(err).context("failed to size price board");
            }
            let addr = libc::mmap(
                std::ptr::null_mut(),
                total_size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd,
                0,
            );
            libc::close(fd);
            if addr == libc::MAP_FAILED {
                return Err(std::io::Error::last_os_error()).context("failed to mmap price board");
            }

            let layout_ptr = addr as *mut PriceBoardLayout;
            std::ptr::write_bytes(layout_ptr as *mut u8, 0, total_size);
            (*layout_ptr).header = PriceBoardHeader {
                magic: PRICE_BOARD_MAGIC,
                version: PRICE_BOARD_VERSION,
                num_domains: 0,
                seq: 0,
                updated_ns: 0,
                reserved: [0; 4],
            };
            fence(Ordering::Release);

            let Some(ptr) = NonNull::new(layout_ptr) else {
                libc::munmap(addr, total_size);
                bail!("mmap returned null pointer for price board");
            };
            Ok(Self {
                ptr,
                seq_guard: Mutex::new(0),
            })
        }
    }

    /// Publish a consistent snapshot of per-domain prices using a seqlock.
    pub fn write(&self, slots: &[DomainPriceSlot]) {
        self.write_at(slots, monotonic_ns());
    }

    fn write_at(&self, slots: &[DomainPriceSlot], updated_ns: u64) {
        let count = slots.len().min(MAX_DOMAINS);
        let mut seq = self.seq_guard.lock();

        // SAFETY: `seq_guard` ensures exclusive writer access; `self.ptr` is
        // properly aligned (page-aligned mmap) and `seq` is 8-byte aligned.
        unsafe {
            let layout = self.ptr.as_ptr();
            let seq_atomic = &*(std::ptr::addr_of!((*layout).header.seq) as *const AtomicU64);

            *seq = seq.wrapping_add(1); // odd: write in progress
            seq_atomic.store(*seq, Ordering::Release);
            fence(Ordering::SeqCst);

            for (i, slot) in slots.iter().take(count).enumerate() {
                std::ptr::write_volatile(std::ptr::addr_of_mut!((*layout).domains[i]), *slot);
            }
            std::ptr::write_volatile(std::ptr::addr_of_mut!((*layout).header.num_domains), count as u32);
            std::ptr::write_volatile(std::ptr::addr_of_mut!((*layout).header.updated_ns), updated_ns);

            fence(Ordering::Release);
            *seq = seq.wrapping_add(1); // even: stable
            seq_atomic.store(*seq, Ordering::Release);
        }
    }
}

impl Drop for PriceBoardWriter {
    fn drop(&mut self) {
        // Mark board empty/stale cleanly before unmapping so external readers
        // immediately detect shutdown without waiting for a staleness timeout.
        self.write_at(&[], 0);
        // SAFETY: `self.ptr` was created by `mmap` with `size_of::<PriceBoardLayout>()`.
        unsafe {
            libc::munmap(
                self.ptr.as_ptr() as *mut libc::c_void,
                std::mem::size_of::<PriceBoardLayout>(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_board_roundtrip_and_drop() {
        let path = std::env::temp_dir().join(format!(
            "iluvatar_price_board_test_{}.shm",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);

        let (lo0, hi0) = cpus_to_mask(&[4, 5, 6, 7]);
        let (lo1, hi1) = cpus_to_mask(&[8, 9, 10, 11, 70]);
        assert_eq!(lo0, 0b1111_0000);
        assert_eq!(hi0, 0);
        assert_eq!(hi1, 1u64 << 6);

        {
            let writer = PriceBoardWriter::create(&path).expect("create price board");
            let slots = [
                DomainPriceSlot {
                    domain_id: 0,
                    cores: 4,
                    cpu_mask_lo: lo0,
                    cpu_mask_hi: hi0,
                    effective_rho: 0.75,
                    active_weight: 2.5,
                    sigma_d: 0.368,
                    p_d: 1.003,
                    speed_slowdown: 1.0,
                },
                DomainPriceSlot {
                    domain_id: 1,
                    cores: 5,
                    cpu_mask_lo: lo1,
                    cpu_mask_hi: hi1,
                    effective_rho: 0.10,
                    active_weight: 0.1,
                    sigma_d: 0.012,
                    p_d: 0.002,
                    speed_slowdown: 1.414,
                },
            ];
            writer.write(&slots);

            let bytes = std::fs::read(&path).expect("read price board bytes");
            assert_eq!(bytes.len(), std::mem::size_of::<PriceBoardLayout>());
            assert_eq!(&bytes[0..8], b"ILUVPRCE");
            let version = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
            let num_domains = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
            let seq = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
            let updated_ns = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
            assert_eq!(version, PRICE_BOARD_VERSION);
            assert_eq!(num_domains, 2);
            assert_eq!(seq, 2);
            assert!(updated_ns > 0);

            let p0 = f64::from_le_bytes(bytes[64 + 48..64 + 56].try_into().unwrap());
            let alpha1 = f64::from_le_bytes(bytes[128 + 56..128 + 64].try_into().unwrap());
            assert!((p0 - 1.003).abs() < 1e-12);
            assert!((alpha1 - 1.414).abs() < 1e-12);
        }

        // After drop, num_domains and updated_ns are cleared cleanly.
        let bytes = std::fs::read(&path).expect("read after drop");
        let num_domains = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        let seq = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let updated_ns = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
        assert_eq!(num_domains, 0);
        assert_eq!(seq, 4);
        assert_eq!(updated_ns, 0);

        let _ = std::fs::remove_file(&path);
    }
}
