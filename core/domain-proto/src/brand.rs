/// Display and installation metadata supplied by the distribution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BrandMetadata {
    pub app_name: &'static str,
    pub cli_bin: &'static str,
    pub daemon_bin: &'static str,
    pub server_bin: &'static str,
    pub review_bin: &'static str,
    pub desktop_bin: &'static str,
    pub data_dir: &'static str,
    pub bundle_id: &'static str,
    pub url_scheme: &'static str,
    pub repository_url: &'static str,
    pub daemon_service_id: &'static str,
}

include!(concat!(env!("OUT_DIR"), "/brand.rs"));
