use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

pub(crate) fn serve_once(
    reply: &'static str,
    check: impl FnOnce(&str, &str, &[u8]) + Send + 'static,
) -> (String, thread::JoinHandle<()>) {
    let mut check = Some(check);
    serve_replies([reply], move |line, headers, body| {
        check.take().unwrap()(line, headers, body)
    })
}

pub(crate) fn serve_replies<const N: usize>(
    replies: [&'static str; N],
    mut check: impl FnMut(&str, &str, &[u8]) + Send + 'static,
) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let handle = thread::spawn(move || {
        for reply in replies {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut headers = String::new();
            loop {
                let mut next = String::new();
                reader.read_line(&mut next).unwrap();
                if next == "\r\n" || next.is_empty() {
                    break;
                }
                headers.push_str(&next);
            }
            let size = headers
                .lines()
                .find_map(|value| {
                    let (name, content) = value.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| content.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            let mut body = vec![0; size];
            reader.read_exact(&mut body).unwrap();
            check(line.trim(), &headers, &body);
            stream.write_all(reply.as_bytes()).unwrap();
        }
    });
    (base, handle)
}
