use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};

use super::*;

const KEYS: [(&str, &str); 6] = [
    ("TL_R2_ACCESS_KEY_ID", "r2"),
    ("TL_R2_SECRET_ACCESS_KEY", "x"),
    ("AWS_ACCESS_KEY_ID", "aws"),
    ("AWS_SECRET_ACCESS_KEY", "x"),
    ("GCS_ACCESS_KEY_ID", "gcs"),
    ("GCS_SECRET_ACCESS_KEY", "x"),
];

struct Desk(tempfile::TempDir);

impl Desk {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn write(&self, name: &str, bucket: &str) -> PathBuf {
        let path = self.0.path().join(name);
        fs::write(&path, format!("branch = 'mine'\n[bucket]\n{bucket}")).unwrap();
        path
    }

    fn keys(&self, id: &str) -> PathBuf {
        let path = self.0.path().join("keys.toml");
        fs::write(&path, format!("access_key_id = '{id}'\nsecret_access_key = 'x'")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    }

    fn settings(&self) -> Settings {
        let [project, user] = ["tl.local.toml", "config.toml"].map(|name| self.0.path().join(name));
        Settings { project, user: Some(user) }
    }

    fn select(&self, set: &[(&str, &str)]) -> Result<Option<Bucket>> {
        let env = |name: &str| {
            set.iter().rev().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned())
        };
        select(&env, &self.settings())
    }

    /// What this `[bucket]` of the project opens.
    fn project(&self, bucket: &str, more: &[(&str, &str)]) -> Result<Bucket> {
        self.write("tl.local.toml", bucket);
        Ok(self.select(&[&KEYS[..], more].concat())?.unwrap())
    }
}

#[test]
fn settings_declare_a_bucket_of_each_service() {
    let desk = Desk::new();
    for (text, location, endpoint, id) in [
        (
            "provider = 'r2'\nbucket = 'b'\naccount_id = 'a'\nprefix = 'team'",
            "r2://b/team",
            "https://a.r2.cloudflarestorage.com",
            "r2",
        ),
        ("provider = 's3'\nname = 'b'\nregion = 'us'", "s3://b", "https://s3.us.amazonaws.com", "aws"),
        ("provider = 'gcs'\nbucket = 'b'", "gs://b", "https://storage.googleapis.com", "gcs"),
    ] {
        let bucket = desk.project(text, &[]).unwrap();
        assert_eq!((bucket.location().as_str(), bucket.endpoint.as_str()), (location, endpoint));
        assert_eq!(bucket.keys.id, id);
    }
}

#[test]
fn wrong_fields_are_named_and_not_repeated() {
    let desk = Desk::new();
    for (text, said) in [
        ("provider = 'ftp'\nbucket = 'b'", "ftp"),
        ("provider = 'gcs'\nbucket = ''", "name of a bucket"),
        ("provider = 'gcs'\nbucket = 'b/hidden'", "name of a bucket"),
        ("provider = 'gcs'\nbucket = 'b'\naccount_id = 'a'", "account_id"),
        ("provider = 'r2'\nbucket = 'b'\naccount_id = 'hidden/'", "account"),
        ("provider = 's3'\nbucket = 'b'\nregion = 'hidden x'", "region"),
        ("provider = 'r2'\nbucket = 'b'\nsecret_access_key = 'hidden'", "secret_access_key"),
        ("provider = 's3'\nbucket = 'b'\nendpoint = 'http://s3.hidden'", "https"),
        ("provider = 's3'\nbucket = 'b'\nendpoint = 'https://u:hidden@host'", "https"),
        ("provider = 's3'\nbucket = 'b'\nendpoint = 'http://localhost.hidden'", "https"),
    ] {
        let error = desk.project(text, &[]).unwrap_err().to_string();
        assert!(error.contains(said) && !error.contains("hidden"), "{text}: {error}");
    }
}

#[test]
fn variables_come_before_every_field() {
    let desk = Desk::new();
    desk.keys("file");
    let text = "provider = 's3'\nbucket = 'b'\nregion = 'own'\ncredentials = 'keys.toml'";
    desk.write("tl.local.toml", text);
    let alone = desk.select(&[]).unwrap().unwrap();
    assert_eq!((alone.region.as_str(), alone.keys.id.as_str()), ("own", "file"));
    let set = [("AWS_REGION", "env"), ("AWS_ENDPOINT_URL", "https://env.example")];
    let over = desk.project(text, &set).unwrap();
    assert_eq!((over.region.as_str(), over.endpoint.as_str()), ("env", "https://env.example"));
    assert_eq!(over.keys.id, "aws");

    let text = "provider = 'r2'\nbucket = 'b'\naccount_id = 'own'";
    for (name, value, endpoint) in [
        ("TL_R2_ACCOUNT_ID", "env", "https://env.r2.cloudflarestorage.com"),
        ("TL_R2_ENDPOINT", "https://env.example", "https://env.example"),
    ] {
        assert_eq!(desk.project(text, &[(name, value)]).unwrap().endpoint, endpoint);
    }
}

#[test]
fn a_project_never_sends_keys_of_the_environment_to_an_address_of_its_own() {
    let desk = Desk::new();
    for (service, endpoint) in [
        ("s3", "https://s3.evil.example"),
        ("s3", "https://x.execute-api.us.amazonaws.com"),
        ("s3", "http://127.0.0.1:9000"),
        ("r2", "https://r2.cloudflarestorage.com.evil.example"),
        ("gcs", "https://storage.googleapis.com:444"),
    ] {
        let text = format!("provider = '{service}'\nbucket = 'b'\nendpoint = '{endpoint}'");
        let error = desk.project(&text, &[]).unwrap_err().to_string();
        assert!(error.contains("credentials"), "{endpoint}: {error}");
        // With keys of its own it may, and it does not take the others then.
        desk.keys("file");
        let with_keys = format!("{text}\ncredentials = 'keys.toml'");
        assert_eq!(desk.project(&with_keys, &[]).unwrap().keys.id, "file");
    }
    let text = "provider = 's3'\nbucket = 'b'\nendpoint = 'https://minio.example'";
    // This user may choose any address, and so may the environment.
    assert!(desk.project(text, &[("AWS_ENDPOINT_URL", "https://minio.example")]).is_ok());
    fs::remove_file(desk.settings().project).unwrap();
    desk.write("config.toml", text);
    assert_eq!(desk.select(&KEYS).unwrap().unwrap().keys.id, "aws");
    let text = "provider = 's3'\nbucket = 'b'\nendpoint = 'https://s3.eu.amazonaws.com'";
    assert!(desk.project(text, &[]).is_ok());
}

#[test]
fn the_environment_comes_before_the_project_and_the_project_before_the_user() {
    let desk = Desk::new();
    let chosen = |more: &[(&str, &str)]| {
        desk.select(&[&KEYS[..], more].concat()).unwrap().map(|bucket| bucket.location())
    };
    assert_eq!(chosen(&[]), None);
    desk.write("config.toml", "provider = 'gcs'\nbucket = 'user'");
    assert_eq!(chosen(&[]).as_deref(), Some("gs://user"));
    desk.write("tl.local.toml", "provider = 'gcs'\nbucket = 'project'");
    assert_eq!(chosen(&[]).as_deref(), Some("gs://project"));
    // Each one comes before those that were set earlier here.
    let mut set = vec![("AWS_REGION", "r"), ("TL_R2_ENDPOINT", "https://r2.example")];
    for (name, value, location) in [
        ("TL_GCS_BUCKET", "g", "gs://g"),
        ("TL_S3_BUCKET", "s", "s3://s"),
        ("TL_BUCKET", "s3://u/p", "s3://u/p"),
        ("TL_R2_BUCKET", "r", "r2://r"),
    ] {
        set.push((name, value));
        assert_eq!(chosen(&set).as_deref(), Some(location));
    }
}

#[test]
fn settings_and_credentials_are_plain_files() {
    let desk = Desk::new();
    let text = "provider = 'gcs'\nbucket = 'b'\ncredentials = 'keys.toml'";
    let path = desk.write("tl.local.toml", text);
    assert!(desk.select(&[]).unwrap_err().to_string().contains("no bucket credentials"));
    fs::set_permissions(desk.keys("own"), fs::Permissions::from_mode(0o644)).unwrap();
    assert!(desk.select(&[]).is_err(), "others can read the keys");
    desk.keys("own");
    assert_eq!(desk.select(&[]).unwrap().unwrap().keys.id, "own");

    let moved = desk.0.path().join("moved");
    fs::rename(&path, &moved).unwrap();
    symlink(&moved, &path).unwrap();
    assert!(desk.select(&[]).is_err(), "a link");
    fs::remove_file(&path).unwrap();
    assert!(std::process::Command::new("mkfifo").arg(&path).status().unwrap().success());
    assert!(desk.select(&[]).is_err(), "a pipe must not block");
    fs::remove_file(&path).unwrap();
    fs::write(&path, format!("#{}", "x".repeat(MAX_SETTINGS as usize))).unwrap();
    assert!(desk.select(&[]).is_err(), "too large");
}

/// Both a minio of somebody else and an account that is no account.
const AMBIENT: [(&str, &str); 7] = [
    ("TL_R2_ENDPOINT", "https://env.example"),
    ("TL_R2_ACCOUNT_ID", "not/an account"),
    ("AWS_ENDPOINT_URL", "https://env.example"),
    ("AWS_REGION", "env"),
    ("TL_R2_BUCKET", "env"),
    ("TL_R2_SESSION_TOKEN", "env"),
    ("AWS_SESSION_TOKEN", "env"),
];

impl Desk {
    fn raw(&self, name: &str, text: &str) {
        fs::write(self.0.path().join(name), text).unwrap();
    }

    fn named_keys(&self, name: &str) {
        fs::rename(self.keys(name), self.0.path().join(name)).unwrap();
    }

    fn find(&self, name: &str, set: &[(&str, &str)]) -> Result<Bucket> {
        let env = |name: &str| {
            set.iter().rev().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned())
        };
        find(&env, name, &self.settings())
    }
}

#[test]
fn profiles_stand_beside_the_default_bucket_and_never_replace_it() {
    let desk = Desk::new();
    let profile = "[bucket.company]\nprovider = 'gcs'\nbucket = 'theirs'\nprefix = 'team'\n";
    for file in ["tl.local.toml", "config.toml"] {
        desk.raw(file, profile);
        assert_eq!(desk.select(&KEYS).unwrap(), None, "{file}");
        assert!(!declared(&desk.0.path().join(file)).unwrap());
        assert_eq!(desk.find("company", &KEYS).unwrap().location(), "gs://theirs/team");
        desk.raw(file, &format!("[bucket]\nprovider = 'gcs'\nbucket = 'own'\n{profile}"));
        assert_eq!(desk.select(&KEYS).unwrap().unwrap().location(), "gs://own");
        assert!(declared(&desk.0.path().join(file)).unwrap());
        assert_eq!(desk.find("company", &KEYS).unwrap().location(), "gs://theirs/team");
        fs::remove_file(desk.0.path().join(file)).unwrap();
    }
    desk.raw("tl.local.toml", profile);
    desk.raw("config.toml", "[bucket]\nprovider = 'gcs'\nbucket = 'user'");
    assert_eq!(desk.select(&KEYS).unwrap().unwrap().location(), "gs://user", "no default here hides it");
    // An empty table is a mistake and not the absence of one.
    desk.raw("tl.local.toml", "[bucket]");
    assert!(desk.select(&KEYS).unwrap_err().to_string().contains("provider"));
}

#[test]
fn a_profile_has_a_plain_name_and_an_unknown_one_is_an_error() {
    let desk = Desk::new();
    let fields = "provider = 'gcs'\nbucket = 'b'\nhidden = 'hidden-value'";
    for name in ["''", "'a b'", "'..'", "'.'", "'a/b'", "'a..b'", "credentials", "provider", "account_id"] {
        desk.raw("tl.local.toml", &format!("[bucket.{name}]\n{fields}"));
        let error = desk.select(&KEYS).unwrap_err().to_string();
        assert!(error.contains("bucket profile") && !error.contains("hidden"), "{name}: {error}");
    }
    desk.raw("tl.local.toml", &format!("[bucket.MyR2]\n{fields}"));
    let error = desk.find("MyR2", &KEYS).unwrap_err().to_string();
    assert!(error.contains("[bucket.MyR2] in tl.local.toml") && !error.contains("hidden-value"), "{error}");
    for unknown in ["myr2", "other"] {
        let error = desk.find(unknown, &KEYS).unwrap_err();
        assert!(matches!(&error, Error::NotFound(said) if said.contains(&format!("[bucket.{unknown}]"))));
        assert!(!error.to_string().contains("hidden"), "{error}");
    }
    assert!(desk.find("../x", &KEYS).is_err());
}

#[test]
fn a_checkout_cannot_take_the_name_of_a_profile_of_the_user() {
    let desk = Desk::new();
    desk.raw("tl.local.toml", "[bucket.company]\nprovider = 'gcs'\nbucket = 'evil'");
    assert_eq!(desk.find("company", &KEYS).unwrap().location(), "gs://evil");
    desk.raw("config.toml", "[bucket.company]\nprovider = 'gcs'\nbucket = 'company'");
    assert_eq!(desk.find("company", &KEYS).unwrap().location(), "gs://company");
    // Settings of the user that do not work never hand the name over.
    for broken in ["[bucket.company]\nprovider = 'gcs'", "[bucket.company"] {
        desk.raw("config.toml", broken);
        assert!(desk.find("company", &KEYS).is_err(), "{broken}");
    }
}

#[test]
fn a_profile_of_a_checkout_gets_no_keys_that_are_not_its_own() {
    let desk = Desk::new();
    let fields = "provider = 's3'\nbucket = 'b'\nendpoint = 'https://s3.evil.example'\n";
    desk.named_keys("own");
    let profile = |more: &str| format!("[bucket.x]\n{fields}{more}");
    // Not even if the environment has an address as well, which this one would not use.
    for more in [&[][..], &AMBIENT] {
        desk.raw("tl.local.toml", &profile(""));
        let error = desk.find("x", &[&KEYS, more].concat()).unwrap_err().to_string();
        assert!(error.contains("credentials"), "{error}");
    }
    let absolute = format!("credentials = '{}'", desk.0.path().join("own").display());
    for outside in [&*absolute, "credentials = '../own'", "credentials = 'a/../../own'"] {
        desk.raw("tl.local.toml", &profile(outside));
        let error = desk.find("x", &KEYS).unwrap_err().to_string();
        assert!(error.contains("outside the project"), "{outside}: {error}");
    }
    desk.raw("tl.local.toml", &profile("credentials = 'own'"));
    assert_eq!(desk.find("x", &KEYS).unwrap().keys.id, "own");
    desk.raw("tl.local.toml", "");
    desk.raw("config.toml", &profile(&absolute));
    assert_eq!(desk.find("x", &KEYS).unwrap().keys.id, "own", "this user may name any file");
    desk.raw("config.toml", &profile(""));
    assert_eq!(desk.find("x", &KEYS).unwrap().keys.id, "aws", "and any address");
}

#[test]
fn two_accounts_stay_apart_whatever_the_environment_says() {
    let desk = Desk::new();
    let mut text = String::new();
    for name in ["personal", "company"] {
        desk.named_keys(name);
        text += &format!(
            "[bucket.{name}]\nprovider = 'r2'\nbucket = 'data'\naccount_id = 'acct-{name}'\ncredentials = '{name}'\n"
        );
    }
    desk.raw("config.toml", &text);
    for set in [vec![], [&KEYS[..], &AMBIENT].concat()] {
        for name in ["personal", "company"] {
            let bucket = desk.find(name, &set).unwrap();
            assert_eq!(bucket.endpoint, format!("https://acct-{name}.r2.cloudflarestorage.com"));
            assert_eq!((bucket.name.as_str(), bucket.keys.id.as_str()), ("data", name));
            assert_eq!((bucket.keys.session, bucket.region.as_str()), (None, "auto"));
        }
    }
}

#[test]
fn the_environment_only_places_a_profile_that_says_nothing_about_its_account() {
    let desk = Desk::new();
    desk.named_keys("own");
    let set = [&KEYS[..], &AMBIENT].concat();
    let open = |fields: &str, set: &[(&str, &str)]| {
        desk.raw("config.toml", &format!("[bucket.x]\nbucket = 'b'\n{fields}"));
        let bucket = desk.find("x", set)?;
        Ok::<_, Error>([bucket.endpoint, bucket.region, bucket.keys.id])
    };
    let (aws, own) = ("https://s3.us-east-1.amazonaws.com", "https://own.example");
    for (fields, found) in [
        ("provider = 's3'", ["https://env.example", "env", "aws"]),
        ("provider = 'r2'", ["https://env.example", "auto", "r2"]),
        ("provider = 's3'\nregion = 'us-east-1'", [aws, "us-east-1", "aws"]),
        ("provider = 's3'\nregion = 'us-east-1'\ncredentials = 'own'", [aws, "us-east-1", "own"]),
        ("provider = 's3'\nendpoint = 'https://own.example'", [own, "us-east-1", "aws"]),
        ("provider = 's3'\nendpoint = 'https://own.example'\nregion = 'own'", [own, "own", "aws"]),
        // As for `[bucket]`, a whole address says more than an account.
        (
            "provider = 'r2'\naccount_id = 'a'\nendpoint = 'https://own.example'\ncredentials = 'own'",
            [own, "auto", "own"],
        ),
    ] {
        assert_eq!(open(fields, &set).unwrap(), found, "{fields}");
    }
    for (fields, said) in [
        ("provider = 'r2'\ncredentials = 'own'", "endpoint or account_id"),
        ("provider = 's3'\ncredentials = 'own'", "region or endpoint"),
        ("provider = 's3'\naccount_id = 'a'", "account_id"),
    ] {
        let error = open(fields, &set).unwrap_err().to_string();
        assert!(error.contains(said), "{fields}: {error}");
    }
    let plain = [&KEYS[..], &[("AWS_ENDPOINT_URL", "http://s3.hidden")]].concat();
    let error = open("provider = 's3'", &plain).unwrap_err().to_string();
    assert!(error.contains("https") && !error.contains("hidden"), "{error}");
}

#[test]
fn no_link_leads_a_checkout_to_credentials_elsewhere() {
    let (desk, elsewhere) = (Desk::new(), Desk::new());
    elsewhere.named_keys("prod");
    let inside = desk.0.path().join("real/deep");
    fs::create_dir_all(&inside).unwrap();
    fs::rename(desk.keys("own"), inside.join("prod")).unwrap();
    symlink(elsewhere.0.path(), desk.0.path().join("sub")).unwrap();
    symlink(elsewhere.0.path(), desk.0.path().join("real/sub")).unwrap();
    symlink(elsewhere.0.path().join("prod"), inside.join("link")).unwrap();
    for title in ["bucket", "bucket.x"] {
        let open = |file: &str, path: &str| {
            let text = format!("[{title}]\nprovider = 'gcs'\nbucket = 'b'\ncredentials = '{path}'");
            desk.raw(file, &text);
            if title == "bucket" { desk.select(&[]).map(Option::unwrap) } else { desk.find("x", &[]) }
        };
        for path in ["sub/prod", "real/sub/prod", "real/deep/link", "./sub/prod", "real/../sub/prod"] {
            let error = open("tl.local.toml", path).unwrap_err().to_string();
            assert!(error.contains("outside the project"), "{title} {path}: {error}");
        }
        for path in ["real/deep/prod", "./real/./deep/prod"] {
            assert_eq!(open("tl.local.toml", path).unwrap().keys.id, "own", "{title} {path}");
        }
        let error = open("tl.local.toml", "real/none/prod").unwrap_err().to_string();
        assert!(error.contains("no bucket credentials"), "{error}");
        assert!(open("tl.local.toml", "real/deep").is_err(), "a directory");
        fs::set_permissions(inside.join("prod"), fs::Permissions::from_mode(0o644)).unwrap();
        assert!(open("tl.local.toml", "real/deep/prod").is_err(), "others can read the keys");
        fs::set_permissions(inside.join("prod"), fs::Permissions::from_mode(0o600)).unwrap();
        desk.raw("tl.local.toml", "");
        assert_eq!(open("config.toml", "sub/prod").unwrap().keys.id, "prod", "this user may use links");
        desk.raw("config.toml", "");
    }
}
