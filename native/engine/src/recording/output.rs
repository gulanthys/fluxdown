//! One sealed volume's decision, stored with the session by its checkpoint CAS.
//! This is not a second publication journal. Only the file transaction chooses
//! an unoccupied leaf, validates the candidate and commits the complete layout.

use super::store::Checkpoint;
use crate::media_output::{OutputPlan, SourceFormat};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io;
use tokio_util::sync::CancellationToken;

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Phase {
    Plugin,
    PluginPending,
    Produce {
        container: String,
        format: Option<String>,
        separate: bool,
    },
    // The plugin grant and its potentially sensitive arguments live only in
    // the current invocation. Even a companion fallback must not replay them.
    InMemoryOnly {
        separate: bool,
    },
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Frozen {
    point: Checkpoint,
    source: String,
    global: String,
    ffmpeg: bool,
    phase: Phase,
}

/// Persist this value in the same row as `Recorded::Sealed`. The checksum
/// detects damaged decisions, not ownership; the run and readback decide that.
#[derive(PartialEq, Eq, Serialize)]
pub(crate) struct Decision {
    v1: Frozen,
    checksum: [u8; 32],
}

impl<'de> Deserialize<'de> for Decision {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Stored {
            v1: Frozen,
            checksum: [u8; 32],
        }
        let stored = Stored::deserialize(input)?;
        let decision = Self::record(stored.v1).map_err(serde::de::Error::custom)?;
        if decision.checksum != stored.checksum {
            return Err(serde::de::Error::custom(
                "damaged recording output decision",
            ));
        }
        Ok(decision)
    }
}

pub(crate) struct Resume {
    pub(crate) source: SourceFormat,
    pub(crate) global: OutputPlan,
    pub(crate) ffmpeg: bool,
    pub(crate) stage: Stage,
}

pub(crate) enum Stage {
    Plugin,
    Produce { plan: OutputPlan, separate: bool },
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

impl Frozen {
    fn checksum(&self) -> io::Result<[u8; 32]> {
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, self)?;
        Ok(hash.finalize().into())
    }

    fn source(&self) -> io::Result<SourceFormat> {
        match self.source.as_str() {
            "mp4" => Ok(SourceFormat::Mp4),
            "ts" => Ok(SourceFormat::Ts),
            "webm" => Ok(SourceFormat::Webm),
            "mkv" => Ok(SourceFormat::Mkv),
            "unknown" => Ok(SourceFormat::Unknown),
            _ => Err(invalid("unsupported recording source format")),
        }
    }
}

impl Decision {
    /// Called once at the seal barrier. Source sniffing and any protocol-specific
    /// default (e.g. classic HLS TS) precede this call, never recovery.
    pub(crate) fn freeze(
        point: Checkpoint,
        source: SourceFormat,
        global: OutputPlan,
        ffmpeg: bool,
        plugin: bool,
    ) -> io::Result<Self> {
        if global != OutputPlan::global(&global.container) {
            return Err(invalid("invalid global recording container"));
        }
        let phase = if plugin {
            Phase::Plugin
        } else {
            Phase::Produce {
                container: global.container.clone(),
                format: None,
                separate: false,
            }
        };
        Self::record(Frozen {
            point,
            source: source.as_str().to_owned(),
            global: global.container,
            ffmpeg,
            phase,
        })
    }

    fn record(v1: Frozen) -> io::Result<Self> {
        Ok(Self {
            checksum: v1.checksum()?,
            v1,
        })
    }

    /// The volume owner has already reopened and verified the exact sealed
    /// inputs. Never consult current settings or infer a lost plugin result.
    pub(crate) fn resume(&self, point: Checkpoint) -> io::Result<Resume> {
        let frozen = &self.v1;
        if frozen.point != point {
            return Err(invalid("stale recording output decision"));
        }
        let global = OutputPlan::global(&frozen.global);
        if global.container != frozen.global {
            return Err(invalid("invalid frozen recording container"));
        }
        let stage = match &frozen.phase {
            Phase::Plugin => Stage::Plugin,
            Phase::PluginPending => return Err(invalid("unresolved recording plugin invocation")),
            Phase::InMemoryOnly { .. } => {
                return Err(invalid("recording output requires a fresh ffmpeg grant"));
            }
            Phase::Produce {
                container,
                format,
                separate,
            } => {
                let plan = if container == &global.container && format.is_none() {
                    global.clone()
                } else {
                    global
                        .with_override(Some(container), format.as_deref(), None, false)
                        .map_err(|_| invalid("invalid frozen recording output plan"))?
                        .filter(|plan| &plan.container == container)
                        .ok_or_else(|| invalid("noncanonical frozen recording container"))?
                };
                Stage::Produce {
                    plan,
                    separate: *separate,
                }
            }
        };
        Ok(Resume {
            source: frozen.source()?,
            global,
            ffmpeg: frozen.ffmpeg,
            stage,
        })
    }

    /// Persist the pending state by checkpoint CAS before invoking the plugin.
    pub(crate) fn dispatch_plugin(self) -> io::Result<Self> {
        if self.v1.phase != Phase::Plugin {
            return Err(invalid("recording plugin cannot be dispatched"));
        }
        Self::record(Frozen {
            phase: Phase::PluginPending,
            ..self.v1
        })
    }

    /// Positive plugin readback only. A plugin-owned product is handled by the
    /// file transaction, not a replayable declaration.
    pub(crate) fn declared(self, plan: OutputPlan) -> io::Result<Self> {
        if self.v1.phase != Phase::PluginPending {
            return Err(invalid("unexpected recording remux declaration"));
        }
        let phase = if plan.ffmpeg_args.is_some() {
            Phase::InMemoryOnly { separate: false }
        } else {
            Phase::Produce {
                container: plan.container,
                format: plan.format,
                separate: false,
            }
        };
        Self::record(Frozen { phase, ..self.v1 })
    }

    /// Only exhausted *paired production* (including no available muxer) can
    /// select sidecar mode. Never call this for cancellation or placement errors.
    pub(crate) fn mux_exhausted(mut self, discard: &CancellationToken) -> io::Result<Self> {
        if discard.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let separate = match &mut self.v1.phase {
            Phase::Produce { separate, .. } | Phase::InMemoryOnly { separate } => separate,
            _ => return Err(invalid("recording mux is not active")),
        };
        if *separate
            || self.v1.point.tracks.secondary.is_none()
            || self.v1.point.plan.targets.secondary.is_none()
        {
            return Err(invalid("recording has no reserved companion output"));
        }
        *separate = true;
        Self::record(self.v1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media_output::{Step, plan_steps};
    use crate::recording::store::host::{Host, MemberFile};
    use crate::recording::store::{
        self, Pair, Plan, Prefix, Recorded, Reopened, Reservation, Run, Stream,
    };
    use std::fs::{self, File};
    use std::path::Path;
    use tempfile::TempDir;

    struct Volume {
        dir: TempDir,
        point: Checkpoint,
    }

    fn pin(dir: &Path, leaf: &str) -> io::Result<MemberFile> {
        let path = dir.join(leaf);
        let file = File::options().read(true).write(true).open(&path)?;
        MemberFile::pin(path, file)
    }

    fn prefix(bytes: &[u8]) -> Prefix {
        Prefix {
            bytes: bytes.len() as u64,
            digest: Sha256::digest(bytes).into(),
        }
    }

    impl Volume {
        fn sealed(pair: bool) -> io::Result<Self> {
            let dir = tempfile::tempdir()?;
            let create = |leaf: &str| -> io::Result<u128> {
                let path = dir.path().join(leaf);
                let file = File::create_new(&path)?;
                Ok(MemberFile::pin(path, file)?.id())
            };
            let plan = Plan {
                task: 7,
                session: 10,
                revision: 2,
                volume: 3,
                operation: u128::MAX,
                intent: create("intent")?,
                tracks: Pair {
                    primary: Stream {
                        member: create("video")?,
                        epoch: 9,
                    },
                    secondary: if pair {
                        Some(Stream {
                            member: create("audio")?,
                            epoch: 10,
                        })
                    } else {
                        None
                    },
                },
                targets: Pair {
                    primary: 1,
                    secondary: pair.then_some(2),
                },
            };
            let point = Checkpoint {
                plan,
                tracks: Pair {
                    primary: prefix(b"video"),
                    secondary: pair.then(|| prefix(b"audio")),
                },
            };
            let volume = Self { dir, point };
            let run = Run {
                plan,
                generation: 3,
            };
            {
                let mut files = volume.host(run, Recorded::Allocated)?;
                assert!(matches!(
                    store::reopen(&mut files, run)?,
                    Reopened::Register(_)
                ));
            }
            fs::write(volume.dir.path().join("video"), b"video")?;
            if pair {
                fs::write(volume.dir.path().join("audio"), b"audio")?;
            }
            let mut files = volume.host(run, Recorded::Sealing(point))?;
            assert!(
                matches!(store::reopen(&mut files, run)?, Reopened::ConfirmSeal(p) if p == point)
            );
            Ok(volume)
        }

        fn host(&self, run: Run, state: Recorded) -> io::Result<impl Reservation + use<>> {
            let dir = self.dir.path();
            Host::new(
                run,
                state,
                pin(dir, "intent")?,
                Pair {
                    primary: pin(dir, "video")?,
                    secondary: run
                        .plan
                        .tracks
                        .secondary
                        .map(|_| pin(dir, "audio"))
                        .transpose()?,
                },
                |_, _| Ok(()),
            )
        }

        fn open(&self, decision: &Decision) -> io::Result<Resume> {
            let run = Run {
                plan: self.point.plan,
                generation: 4,
            };
            let mut files = self.host(run, Recorded::Sealed(self.point))?;
            let Reopened::Local(local) = store::reopen(&mut files, run)? else {
                return Err(invalid("expected a sealed local volume"));
            };
            local.require_exact_inputs()?;
            decision.resume(self.point)
        }
    }

    fn restart(decision: &Decision) -> io::Result<Decision> {
        Ok(serde_json::from_slice(&serde_json::to_vec(decision)?)?)
    }

    #[test]
    fn dual_mux_exhaustion_freezes_companion_and_cancel_preserves_it() -> io::Result<()> {
        let point = Volume::sealed(true)?.point;
        let decision = Decision::freeze(
            point,
            SourceFormat::Mp4,
            OutputPlan::global("mkv"),
            false,
            false,
        )?;
        let initial = restart(&decision)?.resume(point)?;
        let Stage::Produce {
            plan,
            separate: false,
        } = initial.stage
        else {
            panic!("missing paired attempt");
        };
        assert!(
            plan_steps(&plan, &initial.global, initial.source, true, initial.ffmpeg).is_empty()
        );
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(matches!(
            restart(&decision)?.mux_exhausted(&cancelled),
            Err(e) if e.kind() == io::ErrorKind::Interrupted
        ));
        let stop = CancellationToken::new();
        let separate = decision.mux_exhausted(&stop)?;
        let resumed = restart(&separate)?.resume(point)?;
        let Stage::Produce {
            plan,
            separate: true,
        } = resumed.stage
        else {
            panic!("lost companion fallback");
        };
        assert_eq!(
            plan_steps(
                &plan,
                &resumed.global,
                resumed.source,
                false,
                resumed.ffmpeg
            ),
            [Step::Keep { ext: Some("mp4") }]
        );
        assert!(separate.mux_exhausted(&stop).is_err());
        let mut unreserved = point;
        unreserved.plan.targets.secondary = None;
        assert!(
            Decision::freeze(unreserved, initial.source, initial.global, false, false)?
                .mux_exhausted(&stop)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn plugin_is_not_reinvoked_and_its_frozen_plan_survives_restart() -> io::Result<()> {
        let point = Volume::sealed(false)?.point;
        let global = OutputPlan::global("mp4");
        let decision = Decision::freeze(point, SourceFormat::Ts, global, true, true)?;
        let initial = restart(&decision)?.resume(point)?;
        assert!(matches!(initial.stage, Stage::Plugin));
        assert_eq!(initial.source, SourceFormat::Ts);
        assert_eq!(initial.global, OutputPlan::global("mp4"));
        assert!(initial.ffmpeg);
        assert!(
            restart(&decision)?
                .declared(OutputPlan::global("mkv"))
                .is_err()
        );
        let pending = decision.dispatch_plugin()?;
        assert!(restart(&pending)?.resume(point).is_err());
        assert!(restart(&pending)?.dispatch_plugin().is_err());
        let declared = pending.declared(OutputPlan {
            container: "webm".into(),
            format: Some("webm".into()),
            ffmpeg_args: None,
        })?;
        let resumed = restart(&declared)?.resume(point)?;
        let Stage::Produce {
            plan,
            separate: false,
        } = resumed.stage
        else {
            panic!("lost plugin plan");
        };
        assert_eq!(resumed.global, initial.global);
        assert_eq!(plan.container, "webm");
        assert_eq!(plan.format.as_deref(), Some("webm"));
        assert!(plan.ffmpeg_args.is_none());
        let steps = plan_steps(
            &plan,
            &resumed.global,
            resumed.source,
            false,
            resumed.ffmpeg,
        );
        assert!(matches!(steps.first(), Some(Step::Ffmpeg(spec)) if spec.ext == "webm"));
        assert!(restart(&declared)?.dispatch_plugin().is_err());
        assert!(declared.mux_exhausted(&CancellationToken::new()).is_err());
        Ok(())
    }

    #[test]
    fn custom_args_stay_private_and_never_replay_even_after_fallback() -> io::Result<()> {
        let point = Volume::sealed(true)?.point;
        let pending = Decision::freeze(
            point,
            SourceFormat::Ts,
            OutputPlan::global("auto"),
            true,
            true,
        )?
        .dispatch_plugin()?;
        let custom = pending.declared(OutputPlan {
            container: "mp4".into(),
            format: None,
            ffmpeg_args: Some(vec!["-metadata".into(), "title=private-title".into()]),
        })?;
        for decision in [
            restart(&custom)?,
            custom.mux_exhausted(&CancellationToken::new())?,
        ] {
            let saved = serde_json::to_string(&decision)?;
            assert!(!saved.contains("private-title"));
            let restored: Decision = serde_json::from_str(&saved)?;
            assert!(restored.resume(point).is_err());
            assert!(restored.dispatch_plugin().is_err());
        }
        Ok(())
    }

    #[test]
    fn damaged_plan_seal_or_equal_length_track_never_yields_an_output() -> io::Result<()> {
        let volume = Volume::sealed(true)?;
        let decision = Decision::freeze(
            volume.point,
            SourceFormat::Ts,
            OutputPlan::global("auto"),
            true,
            false,
        )?;
        let mut stale = volume.point;
        stale.plan.operation -= 1;
        assert!(decision.resume(stale).is_err());
        let mut next_epoch = volume.point;
        next_epoch.plan.tracks.primary.epoch += 1;
        assert!(decision.resume(next_epoch).is_err());
        let mut changed = volume.point;
        changed.tracks.primary.digest[0] ^= 1;
        assert!(decision.resume(changed).is_err());
        let damaged = serde_json::to_string(&decision)?.replace("\"auto\"", "\"mkv\"");
        assert!(serde_json::from_str::<Decision>(&damaged).is_err());
        assert!(matches!(
            volume.open(&decision)?.stage,
            Stage::Produce {
                separate: false,
                ..
            }
        ));
        let audio = volume.dir.path().join("audio");
        fs::write(&audio, b"other")?;
        assert!(volume.open(&decision).is_err());
        assert_eq!(fs::read(&audio)?, b"other");
        fs::write(&audio, b"audio-tail")?;
        assert!(volume.open(&decision).is_err());
        assert_eq!(fs::read(&audio)?, b"audio-tail");
        fs::write(&audio, b"audio")?;
        let intent = volume.dir.path().join("intent");
        let mut bytes = fs::read(&intent)?;
        bytes.pop().ok_or_else(|| invalid("missing durable seal"))?;
        fs::write(&intent, &bytes)?;
        assert!(volume.open(&decision).is_err());
        assert_eq!(fs::read(&intent)?, bytes);
        Ok(())
    }
}
