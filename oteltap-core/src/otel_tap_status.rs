/// Named status codes returned by the C ABI as signed 32-bit integers.
#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtelTapStatus {
    Ok = 0,
    StartFailed = -1,
    InvalidHandle = -2,
    InvalidArgument = -3,
    PortTaken = -4,
}
