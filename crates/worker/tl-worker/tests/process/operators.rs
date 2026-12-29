//! Operators of the worker process, which `rs-worker` serves as it does for generated code. A generated operator
//! panics where the user's function does.
use std::io::Error as IoError;
use std::time::Duration;

use rs_worker::Call;

const MIB: usize = 1 << 20;

pub fn operators(symbol: &str, call: &mut Call<'_>) -> std::io::Result<()> {
    let input = call.input(0, "x", &[], &[])?;
    let read = |row: usize| input.get::<i64>(0, row);
    let one = |_: &i64| 8;
    match symbol {
        "twice" => call.scalar(|r| Ok(2 * read(r.start)?), one, |out, rows| out[0].column("value", rows)),
        "pid" => {
            call.scalar(|_| Ok(i64::from(std::process::id())), one, |out, rows| out[0].column("value", rows))
        }
        "odd" => call.scalar(
            |r| match read(r.start)? {
                x if x % 2 == 0 => panic!("{x} is even"),
                x => Ok(x),
            },
            one,
            |out, rows| out[0].column("value", rows),
        ),
        "repeat" => call.sequence(
            |r| match read(r.start)? {
                3 => panic!("three is too much"),
                x => Ok(vec![x; x as usize]),
            },
            one,
            |out, rows| out[0].column("value", rows),
        ),
        // The number and its square, on two ports. Fails for 2.
        "pair" => call.scalar(
            |r| match read(r.start)? {
                2 => panic!("two is odd"),
                x => Ok((x, x * x)),
            },
            |_| 16,
            |out, rows| {
                out[0].column("value", rows.iter().map(|row| row.0).collect())?;
                out[1].column("value", rows.iter().map(|row| row.1).collect())
            },
        ),
        // `x` rows on one port and one row on the other.
        "fan" => call.independent(|call, row| {
            let x = read(row.start)?;
            call.leg(row.start, 0, std::iter::repeat_n(x, x as usize), one, |out, rows| {
                out[0].column("value", rows)
            })?;
            call.leg(row.start, 1, std::iter::once(-x), one, |out, rows| out[0].column("value", rows))
        }),
        // Multiples of ten go to port B, all others to port A.
        "either" => call.independent(|call, row| {
            let x = read(row.start)?;
            let port = usize::from(x % 10 == 0);
            call.leg(row.start, port, std::iter::once(x), one, |out, rows| out[0].column("value", rows))
        }),
        "sleep" => loop {
            std::thread::sleep(Duration::from_secs(60));
        },
        "greedy" => call.scalar(
            |r| {
                let x = read(r.start)?;
                if x == 0 { Ok(x) } else { panic!("out of memory: tried to allocate") }
            },
            one,
            |out, rows| out[0].column("value", rows),
        ),
        "grow" => {
            let mut held = Vec::new();
            loop {
                held.push(vec![1_u8; 8 * MIB]);
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        "secret" => {
            let secret = call.input(1, "key", &[], &[])?.get::<String>(0, 0)?;
            Err(IoError::other(format!("rejected the key {secret}")))
        }
        _ => Err(IoError::other("unknown operator")),
    }
}
