use super::*;

#[derive(Default)]
struct Fake {
    host: u32,
    cpus: u32,
    words: Vec<i32>,
    present: bool,
    query_error: Option<Error>,
    buffer_error: Option<Error>,
    host_error: Option<Error>,
    panic_at: Option<&'static str>,
    calls: Vec<&'static str>,
    released_words: Option<usize>,
}
impl Fake {
    fn valid() -> Self {
        Self {
            host: 7,
            cpus: 1,
            words: vec![1, 2, 3, 4],
            present: true,
            ..Default::default()
        }
    }
}
impl Backend for Fake {
    type Buffer = Vec<i32>;
    fn host(&mut self) -> u32 {
        self.calls.push("host");
        self.host
    }
    fn query(&mut self, host: u32) -> Result<Vec<i32>, Error> {
        assert_eq!(host, 7);
        self.calls.push("query");
        assert_ne!(self.panic_at, Some("query"), "controlled query panic");
        match self.query_error {
            Some(error) => Err(error),
            None => Ok(self.words.clone()),
        }
    }
    fn copy(&mut self, words: &Vec<i32>, limit: Limit) -> Result<Vec<Ticks>, Error> {
        self.calls.push("copy");
        assert_ne!(self.panic_at, Some("copy"), "controlled copy panic");
        layout(self.cpus, words.len() as u32, self.present, limit)?;
        copy_words(words, self.cpus, limit)
    }
    fn release_buffer(&mut self, words: Vec<i32>) -> Result<(), Error> {
        self.calls.push("buffer");
        self.released_words = Some(words.len());
        self.buffer_error.map_or(Ok(()), Err)
    }
    fn release_host(&mut self, host: u32) -> Result<(), Error> {
        assert_eq!(host, 7);
        self.calls.push("right");
        self.host_error.map_or(Ok(()), Err)
    }
}

#[test]
fn mach_layout_is_bounded_ordered_and_unsigned() {
    #[cfg(target_os = "macos")]
    assert_eq!(
        [
            libc::CPU_STATE_USER,
            libc::CPU_STATE_SYSTEM,
            libc::CPU_STATE_IDLE,
            libc::CPU_STATE_NICE,
            libc::CPU_STATE_MAX
        ],
        [0, 1, 2, 3, 4]
    );
    assert_eq!(Limit::new(0), Err(Error::Limit));
    assert_eq!(Limit::new(257), Err(Error::Limit));
    let limit = Limit::new(2).unwrap();
    let words = [-1, i32::MIN, 0, 1, 2, 3, 4, 5];
    assert_eq!(
        copy_words(&words, 2, limit).unwrap(),
        vec![
            Ticks {
                cpu: 0,
                user: u32::MAX,
                system: 0x80000000,
                idle: 0,
                nice: 1,
                ..Ticks::default()
            },
            Ticks {
                cpu: 1,
                user: 2,
                system: 3,
                idle: 4,
                nice: 5,
                ..Ticks::default()
            },
        ]
    );
    assert_eq!(layout(3, 12, true, limit), Err(Error::Limit));
    for (cpus, words, present) in [
        (0, 0, false),
        (0, 0, true),
        (1, 0, false),
        (1, 4, false),
        (1, 3, true),
        (1, 5, true),
    ] {
        assert_eq!(layout(cpus, words, present, limit), Err(Error::Shape));
    }
}

#[test]
fn acquisition_releases_exact_owned_resources_on_every_ordinary_exit() {
    let limit = Limit::new(1).unwrap();
    let mut success = Fake::valid();
    assert_eq!(read(&mut success, limit).unwrap().len(), 1);
    assert_eq!(success.calls, ["host", "query", "copy", "buffer", "right"]);
    assert_eq!(success.released_words, Some(4));
    let mut query = Fake {
        query_error: Some(Error::Acquisition(5)),
        ..Fake::valid()
    };
    assert_eq!(read(&mut query, limit), Err(Error::Acquisition(5)));
    assert_eq!(query.calls, ["host", "query", "right"]);
    let mut capped = Fake {
        cpus: 2,
        words: vec![0; 8],
        ..Fake::valid()
    };
    assert_eq!(read(&mut capped, limit), Err(Error::Limit));
    assert_eq!(capped.calls, ["host", "query", "copy", "buffer", "right"]);
    assert_eq!(capped.released_words, Some(8));
    for (cpus, words, present) in [
        (0, vec![], false),
        (0, vec![], true),
        (1, vec![0; 4], false),
        (1, vec![0; 3], true),
    ] {
        let mut shape = Fake {
            cpus,
            words,
            present,
            ..Fake::valid()
        };
        assert_eq!(read(&mut shape, limit), Err(Error::Shape));
        assert_eq!(shape.calls, ["host", "query", "copy", "buffer", "right"]);
    }
    for (buffer_error, host_error, expected) in [
        (Some(Error::Cleanup(11)), None, Error::Cleanup(11)),
        (None, Some(Error::Cleanup(12)), Error::Cleanup(12)),
        (
            Some(Error::Cleanup(11)),
            Some(Error::Cleanup(12)),
            Error::Cleanup(11),
        ),
    ] {
        let mut failed = Fake {
            buffer_error,
            host_error,
            ..Fake::valid()
        };
        assert_eq!(read(&mut failed, limit), Err(expected));
        assert_eq!(failed.calls, ["host", "query", "copy", "buffer", "right"]);
    }
    for host in [0, u32::MAX] {
        let mut absent = Fake {
            host,
            ..Fake::valid()
        };
        assert_eq!(read(&mut absent, limit), Err(Error::HostUnavailable));
        assert_eq!(absent.calls, ["host"]);
    }
}

#[test]
fn acquisition_unwind_retains_cleanup_custody() {
    for panic_at in ["query", "copy"] {
        let mut fake = Fake {
            panic_at: Some(panic_at),
            ..Fake::valid()
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            read(&mut fake, Limit::new(1).unwrap())
        }));
        assert!(result.is_err());
        if panic_at == "copy" {
            assert_eq!(fake.calls, ["host", "query", "copy", "buffer", "right"]);
            assert_eq!(fake.released_words, Some(4));
        } else {
            assert_eq!(fake.calls, ["host", "query", "right"]);
            assert_eq!(fake.released_words, None);
        }
    }
}
