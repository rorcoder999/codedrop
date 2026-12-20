//! LocalSend v2 JSON types. Field names are camelCase on the wire.
//!
//! Optional fields that are `None` are omitted when serialising (never
//! `null`); deserialising accepts both, and ignores unknown fields.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Kind of device; lowercase on the wire. Unknown strings read as `Desktop`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceType {
    Mobile,
    Desktop,
    Web,
    Headless,
    Server,
}

impl DeviceType {
    fn as_str(self) -> &'static str {
        match self {
            DeviceType::Mobile => "mobile",
            DeviceType::Desktop => "desktop",
            DeviceType::Web => "web",
            DeviceType::Headless => "headless",
            DeviceType::Server => "server",
        }
    }
}

impl Serialize for DeviceType {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for DeviceType {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Ok(match s.as_str() {
            "mobile" => DeviceType::Mobile,
            "web" => DeviceType::Web,
            "headless" => DeviceType::Headless,
            "server" => DeviceType::Server,
            _ => DeviceType::Desktop,
        })
    }
}

fn null_as_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// Who a device is and how to reach it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceInfo {
    #[serde(default, deserialize_with = "null_as_default")]
    pub alias: String,
    #[serde(default, deserialize_with = "null_as_default")]
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_type: Option<DeviceType>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download: Option<bool>,
}

/// A multicast announcement: device info plus whether it is a fresh
/// announcement (`true`) or a reply (`false`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Announcement {
    #[serde(flatten)]
    pub info: DeviceInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub announce: Option<bool>,
}

/// One file offered in `prepare-upload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LsFile {
    #[serde(default, deserialize_with = "null_as_default")]
    pub id: String,
    pub file_name: String,
    pub size: u64,
    #[serde(default, deserialize_with = "null_as_default")]
    pub file_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<LsMetadata>,
}

/// Optional file timestamps (ISO 8601 strings).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LsMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accessed: Option<String>,
}

/// Body of `POST /prepare-upload`: the sender and its files, keyed by file id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareUploadRequest {
    pub info: DeviceInfo,
    pub files: BTreeMap<String, LsFile>,
}

/// Reply to `prepare-upload`: the session id and one upload token per
/// accepted file id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareUploadResponse {
    pub session_id: String,
    pub files: BTreeMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_spec_example_shapes() {
        let a: Announcement = serde_json::from_str(
            r#"{"alias":"Nice Orange","version":"2.0",
      "deviceModel":"Samsung","deviceType":"mobile","fingerprint":"abc","port":53317,
      "protocol":"https","download":true,"announce":true}"#,
        )
        .unwrap();
        assert_eq!(a.info.device_type, Some(DeviceType::Mobile));
        assert_eq!(a.announce, Some(true));
        let f: LsFile = serde_json::from_str(
            r#"{"id":"x","fileName":"a/b.png","size":5,
      "fileType":"image/png","sha256":null,"preview":null,
      "metadata":{"modified":"2021-01-01T12:34:56Z","accessed":null}}"#,
        )
        .unwrap();
        assert_eq!(f.file_name, "a/b.png");
    }

    #[test]
    fn unknown_device_type_is_desktop() {
        let d: DeviceInfo = serde_json::from_str(
            r#"{"alias":"x","version":"2.1","deviceType":"toaster","fingerprint":"f"}"#,
        )
        .unwrap();
        assert_eq!(d.device_type, Some(DeviceType::Desktop));
    }

    #[test]
    fn serialises_camel_case() {
        let r = PrepareUploadResponse {
            session_id: "s".into(),
            files: [("f".into(), "t".into())].into(),
        };
        assert_eq!(
            serde_json::to_string(&r).unwrap(),
            r#"{"sessionId":"s","files":{"f":"t"}}"#
        );
    }

    #[test]
    fn device_type_serialises_lowercase_and_none_is_omitted() {
        let d = DeviceInfo {
            alias: "a".into(),
            version: "2.1".into(),
            device_model: None,
            device_type: Some(DeviceType::Headless),
            fingerprint: "f".into(),
            port: Some(53317),
            protocol: None,
            download: Some(false),
        };
        assert_eq!(
            serde_json::to_string(&d).unwrap(),
            r#"{"alias":"a","version":"2.1","deviceType":"headless","fingerprint":"f","port":53317,"download":false}"#
        );
    }

    #[test]
    fn ignores_unknown_fields_and_accepts_absent_or_null() {
        let r: PrepareUploadRequest = serde_json::from_str(
            r#"{"info":{"alias":"x","version":"2.0","deviceModel":null,"fingerprint":"f","extra":1},
                "files":{"1":{"id":"1","fileName":"a","size":1,"fileType":"t","novel":true}},
                "other":[]}"#,
        )
        .unwrap();
        assert_eq!(r.info.device_model, None);
        assert_eq!(r.files["1"].sha256, None);
    }

    #[test]
    fn announcement_round_trips_flattened() {
        let a = Announcement {
            info: DeviceInfo {
                alias: "a".into(),
                version: "2.1".into(),
                device_model: None,
                device_type: None,
                fingerprint: "f".into(),
                port: None,
                protocol: None,
                download: None,
            },
            announce: Some(true),
        };
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, r#"{"alias":"a","version":"2.1","fingerprint":"f","announce":true}"#);
        assert_eq!(serde_json::from_str::<Announcement>(&s).unwrap(), a);
    }
}
