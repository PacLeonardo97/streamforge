//! Configuration-specific hardware validation. Listings are not execution proof.
//!
//! Probes use generated legal frames, the existing subprocess pool and bounded
//! diagnostics. No global provider or metrics server is installed. Child RSS is
//! not hard limited. Refresh after driver/device changes; cached success is not a
//! guarantee about another machine or a different codec/size/pixel configuration.
use super::{Container, Encode, Ffmpeg, StagedOutput, VideoCodec, words};
use crate::core::{CancellationToken, Error, Result};
use std::{
    collections::VecDeque,
    ffi::OsString,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{sync::Mutex, time::Instant};

/// Hardware API, rather than a claim about installed physical hardware.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// CPU encoders and decoders.
    Software,
    /// Apple VideoToolbox.
    VideoToolbox,
    /// NVIDIA NVENC/NVDEC through CUDA.
    Nvidia,
    /// Intel Quick Sync.
    Qsv,
    /// Linux VAAPI.
    Vaapi,
    /// Linux V4L2 memory-to-memory devices.
    V4l2M2m,
    /// Windows D3D11 video decoding; no encoder is implied.
    D3d11va,
    /// Windows DXVA2 decoding; no encoder is implied.
    Dxva2,
}
impl Backend {
    fn supported_here(self) -> bool {
        match self {
            Self::Software => true,
            Self::VideoToolbox => cfg!(target_os = "macos"),
            Self::Vaapi | Self::V4l2M2m => cfg!(target_os = "linux"),
            Self::D3d11va | Self::Dxva2 => cfg!(target_os = "windows"),
            Self::Nvidia | Self::Qsv => cfg!(any(target_os = "linux", target_os = "windows")),
        }
    }
    fn accelerator(self) -> Option<&'static str> {
        match self {
            Self::Software | Self::V4l2M2m => None,
            Self::VideoToolbox => Some("videotoolbox"),
            Self::Nvidia => Some("cuda"),
            Self::Qsv => Some("qsv"),
            Self::Vaapi => Some("vaapi"),
            Self::D3d11va => Some("d3d11va"),
            Self::Dxva2 => Some("dxva2"),
        }
    }
    fn encoder(self, codec: VideoCodec) -> Option<&'static str> {
        match (self, codec) {
            (Self::Software, VideoCodec::H264) => Some("libx264"),
            (Self::Software, VideoCodec::Vp8) => Some("libvpx"),
            (Self::VideoToolbox, VideoCodec::H264) => Some("h264_videotoolbox"),
            (Self::Nvidia, VideoCodec::H264) => Some("h264_nvenc"),
            (Self::Qsv, VideoCodec::H264) => Some("h264_qsv"),
            (Self::Qsv, VideoCodec::Vp8) => Some("vp8_qsv"),
            (Self::Vaapi, VideoCodec::H264) => Some("h264_vaapi"),
            (Self::Vaapi, VideoCodec::Vp8) => Some("vp8_vaapi"),
            (Self::V4l2M2m, VideoCodec::H264) => Some("h264_v4l2m2m"),
            (Self::V4l2M2m, VideoCodec::Vp8) => Some("vp8_v4l2m2m"),
            _ => None,
        }
    }
    fn decoder(self, codec: VideoCodec) -> Option<&'static str> {
        match (self, codec) {
            (_, VideoCodec::Copy) => None,
            (Self::Nvidia, VideoCodec::H264) => Some("h264_cuvid"),
            (Self::Nvidia, VideoCodec::Vp8) => Some("vp8_cuvid"),
            (Self::Qsv, VideoCodec::H264) => Some("h264_qsv"),
            (Self::Qsv, VideoCodec::Vp8) => Some("vp8_qsv"),
            (Self::V4l2M2m, VideoCodec::H264) => Some("h264_v4l2m2m"),
            (Self::V4l2M2m, VideoCodec::Vp8) => Some("vp8_v4l2m2m"),
            (_, VideoCodec::H264) => Some("h264"),
            (_, VideoCodec::Vp8) => Some("vp8"),
        }
    }
}
/// Raw encoder input surface. It is not the pixel organization of compressed bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PixelFormat {
    /// Planar 8-bit 4:2:0.
    Yuv420p,
    /// Semiplanar 8-bit 4:2:0.
    Nv12,
}
impl PixelFormat {
    fn name(self) -> &'static str {
        match self {
            Self::Yuv420p => "yuv420p",
            Self::Nv12 => "nv12",
        }
    }
}
/// Output contract for capability selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// File conversion with the stated container.
    File,
    /// Existing VP8 RTP protocol; H.264 RTP is not claimed by this API.
    Rtp,
}
/// Exact configuration validated by a synthetic probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    /// Video codec; stream copy is not an acceleration operation.
    pub codec: VideoCodec,
    /// Requested file container (also checked before any subprocess starts).
    pub container: Container,
    /// Raw encoder surface format.
    pub pixel_format: PixelFormat,
    /// Even output width in pixels.
    pub width: u16,
    /// Even output height in pixels.
    pub height: u16,
    /// Frames per second, from 1 to 240.
    pub frame_rate: u16,
    /// Explicit encoder thread count, from 1 to 64.
    pub threads: u16,
    /// Positive target bitrate in bits per second.
    pub bit_rate: u32,
    /// Target protocol.
    pub protocol: Protocol,
}
impl Request {
    fn validate(self, max_pixels: u64) -> Result<()> {
        if self.codec == VideoCodec::Copy
            || self.width == 0
            || self.height == 0
            || !self.width.is_multiple_of(2)
            || !self.height.is_multiple_of(2)
            || self.frame_rate == 0
            || self.frame_rate > 240
            || self.threads == 0
            || self.threads > 64
            || self.bit_rate == 0
        {
            return Err(Error::Invalid(
                "invalid hardware probe configuration".into(),
            ));
        }
        if u64::from(self.width) * u64::from(self.height) > max_pixels {
            return Err(Error::Exhausted("hardware probe pixels"));
        }
        if (self.codec == VideoCodec::H264 && self.container == Container::Webm)
            || (self.codec == VideoCodec::Vp8 && self.container == Container::Mp4)
        {
            return Err(Error::Invalid("incompatible codec and container".into()));
        }
        if self.protocol == Protocol::Rtp && self.codec != VideoCodec::Vp8 {
            return Err(Error::Unsupported("RTP encoding currently requires VP8"));
        }
        Ok(())
    }
}
/// A candidate device. Paths are passed as arguments and never shell-expanded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Device {
    /// Requested acceleration API.
    pub backend: Backend,
    /// Optional explicit render device; only VAAPI/QSV accept a path.
    pub path: Option<PathBuf>,
}
impl Device {
    /// Select the backend's default device without claiming it is accessible.
    pub fn automatic(backend: Backend) -> Self {
        Self {
            backend,
            path: None,
        }
    }
    fn validate(&self) -> Result<()> {
        if let Some(path) = &self.path
            && (!matches!(self.backend, Backend::Vaapi | Backend::Qsv)
                || !path.is_absolute()
                || path.as_os_str().is_empty())
        {
            return Err(Error::Invalid("invalid acceleration device path".into()));
        }
        Ok(())
    }
}
/// Evidence from a controlled probe, not from the FFmpeg listing alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Validation {
    /// This API/codec combination has no such operation.
    Unsupported,
    /// The operation was not run (for example an absent required device).
    NotTested,
    /// FFmpeg does not advertise the necessary encoder/decoder.
    NotAdvertised,
    /// A controlled runtime probe failed or produced no confirmed frames.
    Rejected,
    /// Real controlled execution reported the required output frames.
    Verified,
}
/// Direct filesystem evidence for a configured device path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceAccess {
    /// Automatic selection has no separately checked device path.
    Unspecified,
    /// The configured path was opened read/write; this is not codec validation.
    Accessible,
    /// The configured path does not exist.
    Missing,
    /// The operating system denied device access.
    PermissionDenied,
}
/// One exact configuration's capability evidence.
#[derive(Debug, Clone)]
pub struct Capability {
    /// Requested backend and device.
    pub device: Device,
    /// Configuration to which these results apply.
    pub request: Request,
    /// Whether this OS is a candidate for the requested API, not hardware presence.
    pub system_supported: bool,
    /// Accelerator appears in FFmpeg, or the backend has no hwaccel listing.
    pub accelerator_advertised: bool,
    /// Selected encoder appears in FFmpeg.
    pub encoder_advertised: bool,
    /// Selected decoder and necessary acceleration API appear in FFmpeg.
    pub decoder_advertised: bool,
    /// Independent direct path check.
    pub device_access: DeviceAccess,
    /// Actual encode result.
    pub encode: Validation,
    /// Actual decode result using a generated valid clip.
    pub decode: Validation,
}
/// Bounded cache and probe resource policy. Process admission is shared with Ffmpeg.
#[derive(Clone)]
pub struct Config {
    /// Maximum retained parameter-specific capability records (1..=4096).
    pub cache_entries: usize,
    /// Maximum age of inventory and capability records.
    pub cache_ttl: Duration,
    /// Deadline for each subprocess probe, excluding shared admission.
    pub probe_timeout: Duration,
    /// Maximum tested frame area; this is not a child-process RSS quota.
    pub max_pixels: u64,
    /// Maximum encoder/decoder names retained from each listing.
    pub inventory_entries: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            cache_entries: 32,
            cache_ttl: Duration::from_secs(300),
            probe_timeout: Duration::from_secs(5),
            max_pixels: 4096 * 2160,
            inventory_entries: 2048,
        }
    }
}
/// Finite cache counters; no per-viewer or media-path labels are retained.
#[derive(Debug, Clone, Copy)]
pub struct CacheStats {
    /// Current retained capability count.
    pub entries: usize,
    /// Successful cache lookups since construction.
    pub hits: u64,
    /// Completed uncached configuration probes.
    pub probes: u64,
}
struct Inventory {
    at: Instant,
    encoders: Vec<String>,
    decoders: Vec<String>,
    accelerators: Vec<String>,
}
struct State {
    inventory: Option<Inventory>,
    records: VecDeque<(Instant, Capability)>,
    hits: u64,
    probes: u64,
}
/// Owned detector and selector. Clones of the underlying process pool retain its
/// resource limits. Probes are serialized to avoid a cache-stampede task fan-out.
pub struct Manager {
    ffmpeg: Ffmpeg,
    probe: Ffmpeg,
    config: Config,
    state: Mutex<State>,
}
/// An execution-verified encoder selection.
#[derive(Debug, Clone)]
pub struct Selection {
    /// Selected capability; only verified encoders can be selected.
    pub capability: Capability,
    /// Why software was selected: preceding hardware candidates were unusable.
    pub software_fallback: bool,
}
/// Ordered candidates and explicit permission to use a validated CPU encoder.
#[derive(Debug, Clone, Copy)]
pub struct Policy<'a> {
    /// At most eight device candidates, in preference order.
    pub devices: &'a [Device],
    /// Permit one software fallback for unavailable hardware.
    pub allow_software: bool,
}
/// Observable conversion outcome. Attempts are one hardware attempt plus at most
/// one software attempt. Failure never removes or overwrites an existing output.
#[derive(Debug, Clone)]
pub struct Conversion {
    /// Final verified selection.
    pub selection: Selection,
    /// Number of actual conversions, not inventory/probe processes.
    pub attempts: u8,
}
#[derive(Clone)]
pub(super) struct Plan {
    pub(super) backend: Backend,
    pub(super) encoder: &'static str,
    device: Device,
    request: Request,
}
impl Plan {
    pub(super) fn input_args(&self) -> Vec<OsString> {
        match (self.backend, self.device.path.as_ref()) {
            (Backend::Vaapi, path) => vec![
                "-vaapi_device".into(),
                path.map_or_else(
                    || "/dev/dri/renderD128".into(),
                    |p| p.as_os_str().to_owned(),
                ),
            ],
            (Backend::Qsv, Some(path)) => vec!["-qsv_device".into(), path.as_os_str().to_owned()],
            _ => Vec::new(),
        }
    }
    pub(super) fn output_args(&self) -> Vec<OsString> {
        let mut filter = format!(
            "scale={}:{},format={}",
            self.request.width,
            self.request.height,
            self.request.pixel_format.name()
        );
        let pixel = if self.backend == Backend::Vaapi {
            filter.push_str(",hwupload");
            "vaapi"
        } else {
            self.request.pixel_format.name()
        };
        let mut args = words(&[
            "-threads:v",
            &self.request.threads.to_string(),
            "-b:v",
            &self.request.bit_rate.to_string(),
            "-vf",
            &filter,
            "-pix_fmt",
            &format!("+{pixel}"),
            "-r",
            &self.request.frame_rate.to_string(),
        ]);
        if self.backend == Backend::VideoToolbox {
            args.extend(words(&["-allow_sw", "0"]));
        }
        args
    }
}
impl Manager {
    /// Validate limits without starting processes or installing a TLS provider.
    pub fn new(ffmpeg: Ffmpeg, config: Config) -> Result<Self> {
        if config.cache_entries == 0
            || config.cache_entries > 4096
            || config.inventory_entries == 0
            || config.inventory_entries > 8192
            || config.max_pixels == 0
            || config.probe_timeout.is_zero()
            || config.cache_ttl.is_zero()
            || Instant::now().checked_add(config.cache_ttl).is_none()
            || Instant::now().checked_add(config.probe_timeout).is_none()
        {
            return Err(Error::Invalid("invalid hardware detection limits".into()));
        }
        let mut probe = ffmpeg.clone();
        probe.config.timeout = probe.config.timeout.min(config.probe_timeout);
        Ok(Self {
            ffmpeg,
            probe,
            config,
            state: Mutex::new(State {
                inventory: None,
                records: VecDeque::new(),
                hits: 0,
                probes: 0,
            }),
        })
    }
    /// Explicitly invalidate inventory/capability records. Existing selections are
    /// snapshots; consumers should select again after calling this method.
    pub async fn refresh(&self) {
        let mut state = self.state.lock().await;
        state.inventory = None;
        state.records.clear();
    }
    /// Snapshot cache ownership and actual completed-probe counts.
    pub async fn stats(&self) -> CacheStats {
        let state = self.state.lock().await;
        CacheStats {
            entries: state.records.len(),
            hits: state.hits,
            probes: state.probes,
        }
    }
    async fn execute(
        &self,
        args: &[OsString],
        cancel: &CancellationToken,
    ) -> Result<super::ProcessOutput> {
        let _permit = crate::core::bounded(
            cancel,
            self.config.probe_timeout,
            self.probe.process_permit(cancel),
        )
        .await?;
        self.probe
            .run_admitted_detailed(self.probe.config.ffmpeg.as_os_str(), args, cancel)
            .await
    }
    async fn inventory(&self, cancel: &CancellationToken) -> Result<Inventory> {
        let mut lists = Vec::new();
        for option in ["-encoders", "-decoders", "-hwaccels"] {
            let result = self
                .execute(&words(&["-hide_banner", option]), cancel)
                .await?;
            if !result.status.success() {
                return Err(Error::Provider("hardware inventory failed".into()));
            }
            lists.push(parse_listing(
                &result.stdout,
                option == "-hwaccels",
                self.config.inventory_entries,
            )?);
        }
        Ok(Inventory {
            at: Instant::now(),
            encoders: lists.remove(0),
            decoders: lists.remove(0),
            accelerators: lists.remove(0),
        })
    }
    /// Run/check an exact device/profile probe. Timeout, cancellation, I/O and
    /// output-limit errors propagate and are never cached as unavailable hardware.
    pub async fn probe(
        &self,
        device: &Device,
        request: Request,
        cancel: &CancellationToken,
    ) -> Result<Capability> {
        device.validate()?;
        request.validate(self.config.max_pixels)?;
        let mut state = crate::core::bounded(cancel, self.config.probe_timeout, async {
            Ok(self.state.lock().await)
        })
        .await?;
        state
            .records
            .retain(|(at, _)| at.elapsed() < self.config.cache_ttl);
        if let Some(index) = state
            .records
            .iter()
            .position(|(_, c)| c.device == *device && c.request == request)
        {
            let record = state.records.remove(index).ok_or(Error::Task)?;
            let result = record.1.clone();
            state.records.push_back(record);
            state.hits = state.hits.saturating_add(1);
            return Ok(result);
        }
        if state
            .inventory
            .as_ref()
            .is_none_or(|i| i.at.elapsed() >= self.config.cache_ttl)
        {
            state.inventory = Some(self.inventory(cancel).await?);
        }
        let inventory = state.inventory.as_ref().ok_or(Error::Task)?;
        let mut result = self.measure(device, request, inventory, cancel).await?;
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // Runtime proof is independent of the direct filesystem observation.
        result.device = device.clone();
        if state.records.len() == self.config.cache_entries {
            state.records.pop_front();
        }
        state.records.push_back((Instant::now(), result.clone()));
        state.probes = state.probes.saturating_add(1);
        Ok(result)
    }
    async fn measure(
        &self,
        device: &Device,
        request: Request,
        inventory: &Inventory,
        cancel: &CancellationToken,
    ) -> Result<Capability> {
        let backend = device.backend;
        let advertised = backend
            .accelerator()
            .is_none_or(|name| inventory.accelerators.iter().any(|value| value == name));
        let encoder = backend.encoder(request.codec);
        let decoder = backend.decoder(request.codec);
        let encoder_advertised =
            encoder.is_some_and(|name| inventory.encoders.iter().any(|value| value == name));
        let decoder_advertised = advertised
            && decoder.is_some_and(|name| inventory.decoders.iter().any(|value| value == name));
        let access =
            crate::core::bounded(cancel, self.config.probe_timeout, device_access(device)).await?;
        let mut result = Capability {
            device: device.clone(),
            request,
            system_supported: backend.supported_here(),
            accelerator_advertised: advertised,
            encoder_advertised,
            decoder_advertised,
            device_access: access,
            encode: if encoder.is_none() {
                Validation::Unsupported
            } else if !encoder_advertised {
                Validation::NotAdvertised
            } else {
                Validation::NotTested
            },
            decode: if !decoder_advertised {
                Validation::NotAdvertised
            } else {
                Validation::NotTested
            },
        };
        if !result.system_supported
            || matches!(
                access,
                DeviceAccess::Missing | DeviceAccess::PermissionDenied
            )
        {
            return Ok(result);
        }
        if backend == Backend::Vaapi && request.pixel_format != PixelFormat::Nv12 {
            return Ok(result);
        }
        if let Some(encoder) = encoder.filter(|_| encoder_advertised) {
            let plan = Plan {
                backend,
                encoder,
                device: device.clone(),
                request,
            };
            let mut args = synthetic_args(request);
            args.extend(plan.input_args());
            args.extend(words(&[
                "-f",
                "lavfi",
                "-i",
                &synthetic_source(request),
                "-frames:v",
                "2",
                "-an",
                "-c:v",
                encoder,
            ]));
            args.extend(plan.output_args());
            args.extend(words(&["-f", "null", "-"]));
            let output = self.execute(&args, cancel).await?;
            result.encode = if verified_frames(&output, 2) {
                Validation::Verified
            } else {
                Validation::Rejected
            };
        }
        if decoder_advertised
            && Backend::Software
                .encoder(request.codec)
                .is_some_and(|name| inventory.encoders.iter().any(|value| value == name))
        {
            result.decode = self
                .decode_probe(device, request, decoder.ok_or(Error::Task)?, cancel)
                .await?;
        }
        Ok(result)
    }
    async fn decode_probe(
        &self,
        device: &Device,
        request: Request,
        decoder: &str,
        cancel: &CancellationToken,
    ) -> Result<Validation> {
        let software = Backend::Software
            .encoder(request.codec)
            .ok_or(Error::Unsupported("probe fixture codec"))?;
        let mut args = synthetic_args(request);
        args.extend(words(&[
            "-f",
            "lavfi",
            "-i",
            &synthetic_source(request),
            "-frames:v",
            "2",
            "-an",
            "-c:v",
            software,
            "-f",
            "matroska",
            "pipe:1",
        ]));
        // Fixture bytes are bounded by the same stdout budget as every subprocess.
        // Binary fixture output must not share its pipe with progress text.
        let progress = args
            .iter()
            .position(|arg| arg == "-progress")
            .ok_or(Error::Task)?;
        args.drain(progress..progress + 2);
        args.extend(words(&["-threads:v", &request.threads.to_string()]));
        let fixture = self
            .probe
            .run(self.probe.config.ffmpeg.as_os_str(), &args, cancel)
            .await?;
        if fixture.stdout.is_empty() {
            return Ok(Validation::Rejected);
        }
        let staging = StagedOutput::new(std::env::temp_dir()).await?;
        let path = staging.path().join("fixture.mkv");
        let result = async {
            tokio::fs::write(&path, fixture.stdout).await?;
            let mut args = synthetic_args(request);
            let mut required_surface = None;
            if let Some(hwaccel) = device.backend.accelerator() {
                let surface = match device.backend {
                    Backend::VideoToolbox => "videotoolbox_vld",
                    Backend::D3d11va => "d3d11",
                    Backend::Dxva2 => "dxva2_vld",
                    other => other.accelerator().ok_or(Error::Task)?,
                };
                required_surface = Some(surface);
                args.extend(words(&[
                    "-hwaccel",
                    hwaccel,
                    "-hwaccel_output_format",
                    surface,
                ]));
            }
            if let Some(path) = &device.path {
                args.push("-hwaccel_device".into());
                args.push(path.as_os_str().to_owned());
            }
            args.extend(words(&["-c:v", decoder, "-i"]));
            args.push(path.into_os_string());
            if let Some(surface) = required_surface {
                // Strict output format prevents a successful CPU decode from
                // being mistaken for proof of hardware-frame delivery.
                args.extend(words(&["-pix_fmt", &format!("+{surface}")]));
            }
            args.extend(words(&["-frames:v", "2", "-an", "-f", "null", "-"]));
            let output = self.execute(&args, cancel).await?;
            Ok(if verified_frames(&output, 2) {
                Validation::Verified
            } else {
                Validation::Rejected
            })
        }
        .await;
        staging.close().await?;
        result
    }
    /// Select a verified encoder in caller preference order. At most eight
    /// hardware candidates are admitted. Software fallback is explicit and
    /// itself execution-validated. Operational errors propagate without retry.
    pub async fn select(
        &self,
        request: Request,
        devices: &[Device],
        allow_software: bool,
        cancel: &CancellationToken,
    ) -> Result<Selection> {
        request.validate(self.config.max_pixels)?;
        if devices.len() > 8 {
            return Err(Error::Exhausted("hardware preferences"));
        }
        for device in devices {
            let capability = self.probe(device, request, cancel).await?;
            if capability.encode == Validation::Verified {
                return Ok(Selection {
                    capability,
                    software_fallback: false,
                });
            }
        }
        if allow_software {
            let capability = self
                .probe(&Device::automatic(Backend::Software), request, cancel)
                .await?;
            if capability.encode == Validation::Verified {
                return Ok(Selection {
                    capability,
                    software_fallback: !devices.is_empty(),
                });
            }
        }
        Err(Error::Unsupported(
            "no execution-validated encoder for this configuration",
        ))
    }
    /// Convert with a verified encoder and atomic no-replace output publication.
    /// Only an explicit backend-unavailable diagnostic allows one software retry.
    /// Invalid media is probed before selection; cancellation, limits, timeouts,
    /// filesystem/security errors and unknown subprocess failures never retry.
    pub async fn convert(
        &self,
        input: &Path,
        output: &Path,
        options: &Encode,
        request: Request,
        policy: Policy<'_>,
        cancel: &CancellationToken,
    ) -> Result<Conversion> {
        let Policy {
            devices,
            allow_software,
        } = policy;
        options.validate()?;
        request.validate(self.config.max_pixels)?;
        if options.video != request.codec
            || options
                .threads
                .is_some_and(|value| value != request.threads)
            || options
                .video_bitrate
                .is_some_and(|value| value != request.bit_rate)
            || options.container != request.container
            || request.protocol != Protocol::File
        {
            return Err(Error::Invalid(
                "conversion and validated profile differ".into(),
            ));
        }
        super::ensure_destination_missing(&super::absolute_output(output).await?).await?;
        self.ffmpeg.probe(input, cancel).await?;
        let mut selection = self
            .select(request, devices, allow_software, cancel)
            .await?;
        let plan = plan_for(&selection)?;
        let attempt = self
            .ffmpeg
            .convert_selected(input, output, options, Some(&plan), cancel)
            .await?;
        let mut attempts = 1;
        if attempt.unavailable && allow_software && plan.backend != Backend::Software {
            self.refresh().await;
            selection = self.select(request, &[], true, cancel).await?;
            selection.software_fallback = true;
            let attempt = self
                .ffmpeg
                .convert_selected(input, output, options, Some(&plan_for(&selection)?), cancel)
                .await?;
            attempt.result?;
            attempts = 2;
        } else {
            attempt.result?;
        }
        Ok(Conversion {
            selection,
            attempts,
        })
    }
}
fn plan_for(selection: &Selection) -> Result<Plan> {
    let capability = &selection.capability;
    Ok(Plan {
        backend: capability.device.backend,
        encoder: capability
            .device
            .backend
            .encoder(capability.request.codec)
            .ok_or(Error::Unsupported("encoder"))?,
        device: capability.device.clone(),
        request: capability.request,
    })
}
async fn device_access(device: &Device) -> Result<DeviceAccess> {
    let Some(path) = &device.path else {
        return Ok(DeviceAccess::Unspecified);
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        match tokio::fs::metadata(path).await {
            Ok(metadata) if !metadata.file_type().is_char_device() => {
                return Err(Error::Invalid(
                    "acceleration path must name a character device".into(),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(DeviceAccess::Missing);
            }
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                return Ok(DeviceAccess::PermissionDenied);
            }
            Err(error) => return Err(error.into()),
        }
    }
    match tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .await
    {
        Ok(_) => Ok(DeviceAccess::Accessible),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(DeviceAccess::Missing),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            Ok(DeviceAccess::PermissionDenied)
        }
        Err(error) => Err(error.into()),
    }
}
fn synthetic_args(request: Request) -> Vec<OsString> {
    words(&[
        "-hide_banner",
        "-v",
        "error",
        "-nostdin",
        "-n",
        "-filter_threads",
        &request.threads.to_string(),
        "-threads",
        &request.threads.to_string(),
        "-progress",
        "pipe:1",
    ])
}
fn synthetic_source(request: Request) -> String {
    format!(
        "testsrc2=size={}x{}:rate={}",
        request.width, request.height, request.frame_rate
    )
}
fn verified_frames(output: &super::ProcessOutput, minimum: u64) -> bool {
    output.status.success()
        && String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| {
                line.strip_prefix("frame=")
                    .and_then(|value| value.trim().parse::<u64>().ok())
            })
            .any(|frames| frames >= minimum)
}
fn parse_listing(output: &[u8], accelerator: bool, limit: usize) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for line in String::from_utf8_lossy(output).lines() {
        let fields: Vec<_> = line.split_whitespace().take(3).collect();
        let name = if accelerator {
            if fields.len() != 1 {
                continue;
            }
            fields[0]
        } else {
            if fields.len() < 2 || fields[0].len() != 6 || !fields[0].starts_with(['V', 'A', 'S']) {
                continue;
            }
            fields[1]
        };
        if name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            continue;
        }
        if !names.iter().any(|value| value == name) {
            if names.len() == limit {
                return Err(Error::Exhausted("hardware inventory"));
            }
            names.push(name.to_owned());
        }
    }
    Ok(names)
}
pub(super) fn backend_unavailable(stderr: &[u8], backend: Backend) -> bool {
    let message = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    if [
        "invalid data",
        "invalid argument",
        "permission denied",
        "no such file",
        "not on whitelist",
        "protocol not found",
        "corrupt",
        "error while decoding",
    ]
    .iter()
    .any(|s| message.contains(s))
    {
        return false;
    }
    let (context, diagnostics): (&str, &[&str]) = match backend {
        Backend::Nvidia => (
            "nvenc",
            &[
                "no capable devices found",
                "no nvenc capable devices",
                "cannot load libcuda",
                "cannot load nvcuda",
            ],
        ),
        Backend::VideoToolbox => ("videotoolbox", &["cannot create compression session"]),
        Backend::Vaapi => (
            "vaapi",
            &["failed to initialise vaapi", "device creation failed"],
        ),
        Backend::Qsv => (
            "qsv",
            &[
                "error initializing an mfx session",
                "failed to create a qsv device",
            ],
        ),
        Backend::V4l2M2m => ("v4l2m2m", &["could not find a valid device"]),
        _ => return false,
    };
    message.contains(context) && diagnostics.iter().any(|value| message.contains(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> Request {
        Request {
            codec: VideoCodec::Vp8,
            container: Container::Webm,
            pixel_format: PixelFormat::Yuv420p,
            width: 64,
            height: 48,
            frame_rate: 10,
            threads: 1,
            bit_rate: 100_000,
            protocol: Protocol::File,
        }
    }

    #[test]
    fn rejects_incompatible_profiles_and_excessive_allocations() {
        assert!(request().validate(64 * 48).is_ok());
        assert!(matches!(request().validate(1), Err(Error::Exhausted(_))));
        assert!(
            Request {
                width: 63,
                ..request()
            }
            .validate(10000)
            .is_err()
        );
        assert!(
            Request {
                container: Container::Mp4,
                ..request()
            }
            .validate(10000)
            .is_err()
        );
        assert!(
            Request {
                codec: VideoCodec::H264,
                container: Container::Mp4,
                protocol: Protocol::Rtp,
                ..request()
            }
            .validate(10000)
            .is_err()
        );
    }

    #[test]
    fn inventory_is_bounded_and_not_execution_proof() {
        let list = b"Encoders:\n V..... libvpx description\n V..... libx264 description\n";
        assert_eq!(
            parse_listing(list, false, 2).unwrap(),
            ["libvpx", "libx264"]
        );
        assert!(matches!(
            parse_listing(list, false, 1),
            Err(Error::Exhausted(_))
        ));
        assert!(
            parse_listing(b" V..... ../bad path", false, 2)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn backend_failures_require_matching_context_and_exclude_input_errors() {
        let failure = b"[h264_nvenc @ 0] No NVENC capable devices found";
        assert!(backend_unavailable(failure, Backend::Nvidia));
        assert!(!backend_unavailable(failure, Backend::VideoToolbox));
        assert!(!backend_unavailable(failure, Backend::Software));
        assert!(!backend_unavailable(
            b"h264_nvenc: No capable devices found; Invalid data",
            Backend::Nvidia
        ));
        assert!(!backend_unavailable(
            b"h264_nvenc: permission denied; No capable devices found",
            Backend::Nvidia
        ));
        assert!(!backend_unavailable(b"unknown failure", Backend::Nvidia));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn advertised_zero_exit_without_frames_is_rejected_and_timeout_is_not_cached() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("hardware-probe");
        tokio::fs::write(&executable, b"#!/bin/sh\ncase \"$*\" in\n *-encoders*) printf ' V..... libvpx encoder\\n';;\n *-decoders*) printf ' V..... vp8 decoder\\n';;\n *-hwaccels*) printf 'Hardware acceleration methods:\\n';;\n *) exit 0;;\nesac\n").await.unwrap();
        tokio::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))
            .await
            .unwrap();
        let manager = Manager::new(
            Ffmpeg::new(super::super::Config {
                ffmpeg: executable,
                ..Default::default()
            })
            .unwrap(),
            Config::default(),
        )
        .unwrap();
        let token = CancellationToken::new();
        let capability = manager
            .probe(&Device::automatic(Backend::Software), request(), &token)
            .await
            .unwrap();
        assert!(capability.encoder_advertised);
        assert_eq!(capability.encode, Validation::Rejected);
        assert_eq!(capability.decode, Validation::Rejected);
        assert!(manager.select(request(), &[], true, &token).await.is_err());
        let sleeping = dir.path().join("sleeping-probe");
        tokio::fs::write(&sleeping, b"#!/bin/sh\nexec sleep 30\n")
            .await
            .unwrap();
        tokio::fs::set_permissions(&sleeping, std::fs::Permissions::from_mode(0o700))
            .await
            .unwrap();
        let manager = Manager::new(
            Ffmpeg::new(super::super::Config {
                ffmpeg: sleeping,
                ..Default::default()
            })
            .unwrap(),
            Config {
                probe_timeout: Duration::from_millis(50),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(matches!(
            manager
                .probe(&Device::automatic(Backend::Software), request(), &token)
                .await,
            Err(Error::Timeout)
        ));
        assert_eq!(manager.stats().await.entries, 0);
    }
}
