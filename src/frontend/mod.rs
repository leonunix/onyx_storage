pub(crate) mod devices;

#[cfg(target_os = "linux")]
pub mod control;
#[cfg(target_os = "linux")]
pub mod leftovers;
#[cfg(target_os = "linux")]
mod links;
#[cfg(target_os = "linux")]
pub mod ublk;

#[cfg(not(target_os = "linux"))]
pub mod ublk {
    // Stub for non-Linux platforms (ublk is Linux-only)
}
