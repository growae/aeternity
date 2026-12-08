use super::*;
use std::io::{Cursor, Read};

#[test]
fn offline_proc_stat_preserves_native_fields_wrap_and_selected_count() {
    let bytes = include_bytes!("../../test-data/linux-proc-stat-ordinary.txt");
    let mut reader = Cursor::new(bytes);
    let got = parse(&mut reader, 2, Limit::new(2).unwrap()).unwrap();
    assert_eq!(
        got,
        vec![
            Ticks {
                cpu: 0,
                user: 10,
                nice: 2,
                system: 3,
                idle: 85,
                wait: 7,
                hard_irq: 11,
                soft_irq: 13,
                steal: 17
            },
            Ticks {
                cpu: 2,
                user: 1,
                nice: 2,
                system: 3,
                idle: 4,
                wait: 5,
                hard_irq: 6,
                soft_irq: 7,
                steal: 8
            },
        ]
    );
    let mut rest = String::new();
    reader.read_to_string(&mut rest).unwrap();
    assert_eq!(rest, "intr this remainder is deliberately not parsed\n");
    let first = parse(&mut Cursor::new(bytes), 1, Limit::new(2).unwrap()).unwrap();
    assert_eq!(first, vec![got[0]]);
}

#[test]
fn offline_proc_stat_bounds_and_bad_rows_fail_without_partial_snapshot() {
    let limit = Limit::new(2).unwrap();
    let mut untouched = Cursor::new(b"aggregate\ncpu0 1 2 3 4 5 6 7 8\n");
    assert_eq!(parse(&mut untouched, 3, limit), Err(Error::Limit));
    assert_eq!(untouched.position(), 0);
    assert_eq!(parse(&mut untouched, 0, limit), Err(Error::Shape));
    assert_eq!(untouched.position(), 0);
    for bytes in [
        b"".as_slice(),
        b"aggregate\n",
        b"aggregate\ncpu0 1 2 3\n",
        b"aggregate\ncpu 1 2 3 4 5 6 7 8\n",
        b"aggregate\ncpu0 18446744073709551616 2 3 4 5 6 7 8\n",
        b"aggregate\ncpu0 -1 2 3 4 5 6 7 8\n",
    ] {
        assert_eq!(parse(&mut Cursor::new(bytes), 1, limit), Err(Error::Shape));
    }
    let mut long = vec![b' '; 256];
    long.push(b'\n');
    assert_eq!(parse(&mut Cursor::new(long), 1, limit), Err(Error::Limit));
    let missing_second = b"aggregate\ncpu0 1 2 3 4 5 6 7 8\n";
    assert_eq!(
        parse(&mut Cursor::new(missing_second), 2, limit),
        Err(Error::Shape)
    );
    let no_newline = b"aggregate\ncpu0 1 2 3 4 5 6 7 8";
    assert_eq!(
        parse(&mut Cursor::new(no_newline), 1, limit).unwrap().len(),
        1
    );
}

#[test]
fn offline_proc_stat_read_error_keeps_its_actual_os_code() {
    struct Failed;
    impl Read for Failed {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::from_raw_os_error(5))
        }
    }
    impl BufRead for Failed {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            Err(io::Error::from_raw_os_error(5))
        }
        fn consume(&mut self, _: usize) {}
    }
    assert_eq!(
        parse(&mut Failed, 1, Limit::new(1).unwrap()),
        Err(Error::Acquisition(5))
    );
}
