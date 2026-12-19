// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::kstat::ConvertNamedData;
use crate::kstat::Error;
use crate::kstat::KstatList;
use crate::kstat::KstatTarget;
use crate::kstat::hrtime_to_utc;
use kstat_rs::Data;
use kstat_rs::Kstat;
use oximeter::FieldType;
use oximeter::FieldValue;
use oximeter::Sample;
use oximeter::Target;

oximeter::use_timeseries!("sled-system.toml");
pub use self::sled_system::SledSystem as SledSystemTarget;

#[derive(Clone, Debug)]
pub struct SledSystem {
    pub target: SledSystemTarget,
    pub time_synced: bool,
}

impl SledSystem {
    pub fn new(target: SledSystemTarget, time_synced: bool) -> Self {
        Self { target, time_synced }
    }
}

impl KstatTarget for SledSystem {
    fn interested(&self, kstat: &Kstat<'_>) -> bool {
        self.time_synced
            && kstat.ks_module == "unix"
            && kstat.ks_instance == 0
            && kstat.ks_name == "system_misc"
    }

    fn to_samples(
        &self,
        kstats: KstatList<'_, '_>,
    ) -> Result<Vec<Sample>, Error> {
        let mut samples = Vec::new();

        for (_, kstat, data) in kstats.iter() {
            let snapshot_time = hrtime_to_utc(kstat.ks_snaptime)?;

            let Data::Named(named) = data else {
                return Err(Error::ExpectedNamedKstat);
            };

            let boot_time = named
                .iter()
                .find(|n| n.name == "boot_time")
                .ok_or(Error::NoSuchKstat)?
                .value
                .as_u32()?;

            let metric = sled_system::BootTime { datum: u64::from(boot_time) };
            let sample = Sample::new_with_timestamp(
                snapshot_time,
                &self.target,
                &metric,
            )
            .map_err(Error::Sample)?;
            samples.push(sample);
        }

        Ok(samples)
    }
}

impl Target for SledSystem {
    fn name(&self) -> &'static str {
        self.target.name()
    }

    fn field_names(&self) -> &'static [&'static str] {
        self.target.field_names()
    }

    fn field_types(&self) -> Vec<FieldType> {
        self.target.field_types()
    }

    fn field_values(&self) -> Vec<FieldValue> {
        self.target.field_values()
    }
}

#[cfg(all(test, target_os = "illumos"))]
mod tests {
    use super::*;
    use kstat_rs::Ctl;
    use uuid::Uuid;
    use uuid::uuid;

    const RACK_ID: Uuid = uuid!("de784702-cafb-41a9-b3e5-93af189def29");
    const SLED_ID: Uuid = uuid!("88240343-5262-45f4-86f1-3c82fe383f2a");
    const SLED_MODEL: &str = "fake-gimlet";
    const SLED_REVISION: u32 = 1;
    const SLED_SERIAL: &str = "fake-serial";

    fn test_target() -> SledSystemTarget {
        SledSystemTarget {
            rack_id: RACK_ID,
            sled_id: SLED_ID,
            sled_model: SLED_MODEL.into(),
            sled_revision: SLED_REVISION,
            sled_serial: SLED_SERIAL.into(),
        }
    }

    #[test]
    fn test_kstat_interested() {
        let mut system = SledSystem::new(test_target(), false);

        let ctl = Ctl::new().unwrap();
        let ctl = ctl.update().unwrap();
        let kstat = ctl
            .filter(Some("unix"), Some(0), Some("system_misc"))
            .next()
            .unwrap();

        assert!(!system.interested(&kstat));

        system.time_synced = true;
        assert!(system.interested(&kstat));

        if let Some(other_kstat) =
            ctl.filter(Some("unix"), Some(0), Some("system_pages")).next()
        {
            assert!(!system.interested(&other_kstat));
        }
    }

    #[test]
    fn test_sled_system_samples() {
        let system = SledSystem::new(test_target(), true);
        let ctl = Ctl::new().unwrap();
        let ctl = ctl.update().unwrap();

        let mut kstat = ctl
            .filter(Some("unix"), Some(0), Some("system_misc"))
            .next()
            .unwrap();
        let creation_time = hrtime_to_utc(kstat.ks_crtime).unwrap();
        let data = ctl.read(&mut kstat).unwrap();
        let samples =
            system.to_samples(&[(creation_time, kstat, data)]).unwrap();

        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].timeseries_name, "sled_system:boot_time");
    }
}
