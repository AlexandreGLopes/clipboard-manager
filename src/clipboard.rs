use std::{
    io::Read,
    sync::{
        Arc,
        atomic::{self},
    },
    time::Duration, // ADICIONE ESTE IMPORT
};

use cosmic::iced::{futures::SinkExt, stream::channel};
use futures::Stream;
use itertools::Itertools;
use tokio::sync::mpsc;

use crate::{clipboard_watcher, config::PRIVATE_MODE, db::MimeDataMap};

#[derive(Debug, Clone)]
pub enum ClipboardMessage {
    Connected,
    Data(MimeDataMap),
    /// Means that the source was closed, or the compurer just started
    /// This means the clipboard manager must become the source, by providing the last entry
    EmptyKeyboard,
    Error(ClipboardError),
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum ClipboardError {
    #[error(transparent)]
    Watch(Arc<clipboard_watcher::Error>),
}

enum WatchRes<I> {
    Some(I),
    None,
    Err(clipboard_watcher::Error),
}

pub fn sub() -> impl Stream<Item = ClipboardMessage> {
    channel(500, move |mut output| {
        async move {
            match clipboard_watcher::Watcher::init() {
                Ok(mut clipboard_watcher) => {
                    let (tx, mut rx) = mpsc::channel(5);

                    tokio::task::spawn_blocking(move || {
                        loop {
                            debug!("start watching");
                            match clipboard_watcher
                                .start_watching(clipboard_watcher::Seat::Unspecified)
                            {
                                Ok(res) => {
                                    if !PRIVATE_MODE.load(atomic::Ordering::Relaxed) {
                                        tx.blocking_send(WatchRes::Some(res)).unwrap();
                                    } else {
                                        info!("private mode")
                                    }
                                }
                                Err(e) => match e {
                                    clipboard_watcher::Error::ClipboardEmpty => {
                                        tx.blocking_send(WatchRes::None).unwrap();
                                    }
                                    _ => {
                                        tx.blocking_send(WatchRes::Err(e)).unwrap();
                                        break;
                                    }
                                },
                            }
                        }
                    });
                    output.send(ClipboardMessage::Connected).await.unwrap();

                    let mut i = 0;
                    loop {
                        let s = debug_span!("", i);
                        let _s = s.enter();
                        i += 1;

                        match rx.recv().await {
                            Some(WatchRes::Some(res)) => {
                                let mut data = MimeDataMap::new();

                                // DEBUG: Mostrar o que foi recebido
                                eprintln!("=== DEBUG CLIPBOARD WATCHER ===");
                                eprintln!("Número de pipes MIME recebidos: {}", res.len());

                                for (i, (mime_type, pipe)) in res.into_iter().enumerate() {
                                    eprintln!("  Processando item {}: MIME = '{}'", i, mime_type);

                                    // SOLUÇÃO: Usar uma thread com timeout
                                    let read_result = tokio::task::spawn_blocking(move || {
                                        let mut pipe = pipe;
                                        let mut contents = Vec::new();
                                        let mut buf = [0u8; 8192];
                                        let start = std::time::Instant::now();

                                        loop {
                                            // Timeout de 50ms
                                            if start.elapsed() > Duration::from_millis(50) {
                                                eprintln!("    ⏰ TIMEOUT após 50ms");
                                                return Err((
                                                    mime_type,
                                                    std::io::Error::new(
                                                        std::io::ErrorKind::TimedOut,
                                                        "Timeout reading pipe",
                                                    ),
                                                ));
                                            }

                                            match pipe.read(&mut buf) {
                                                Ok(0) => break, // EOF
                                                Ok(n) => {
                                                    contents.extend_from_slice(&buf[..n]);

                                                    // Limitar tamanho (prevenção)
                                                    if contents.len() > 10_000_000 {
                                                        eprintln!(
                                                            "    ⚠️  Dados muito grandes (>10MB)"
                                                        );
                                                        break;
                                                    }
                                                }
                                                Err(e)
                                                    if e.kind()
                                                        == std::io::ErrorKind::WouldBlock =>
                                                {
                                                    // Não há dados disponíveis agora
                                                    std::thread::sleep(Duration::from_micros(100));
                                                    continue;
                                                }
                                                Err(e) => {
                                                    return Err((mime_type, e));
                                                }
                                            }
                                        }

                                        Ok((mime_type, contents))
                                    })
                                    .await;

                                    match read_result {
                                        Ok(Ok((mime_type, contents))) => {
                                            if contents.is_empty() {
                                                debug!("data is empty: {mime_type}");
                                                eprintln!("    Tamanho: 0 bytes (VAZIO)");
                                            } else {
                                                eprintln!("    Tamanho: {} bytes", contents.len());
                                                data.insert(mime_type, contents);
                                            }
                                        }
                                        Ok(Err((mime_type, e))) => {
                                            eprintln!(
                                                "    ❌ ERRO na leitura de '{}': {}",
                                                mime_type, e
                                            );
                                        }
                                        Err(_) => {
                                            eprintln!("    💥 THREAD PANIC - ignorando");
                                        }
                                    }
                                }
                                eprintln!("===============================");

                                if !data.is_empty() {
                                    let mimes = data
                                        .iter()
                                        .map(|(m, d)| (m.to_string(), d.len()))
                                        .collect_vec();

                                    debug!("send mime types to db: {mimes:?}");

                                    // DEBUG extra
                                    eprintln!("✅ Enviando {} formatos para o app", data.len());

                                    output.send(ClipboardMessage::Data(data)).await.unwrap();
                                } else {
                                    eprintln!("⚠️  Nenhum dado válido coletado");
                                }
                            }

                            Some(WatchRes::None) => {
                                debug!("empty keyboard");
                                output.send(ClipboardMessage::EmptyKeyboard).await.unwrap();
                            }
                            Some(WatchRes::Err(e)) => {
                                output
                                    .send(ClipboardMessage::Error(ClipboardError::Watch(e.into())))
                                    .await
                                    .unwrap();
                                std::future::pending::<()>().await;
                            }
                            None => {
                                std::future::pending::<()>().await;
                            }
                        }
                    }
                }

                Err(e) => {
                    // todo: how to cancel properly?
                    // https://github.com/pop-os/cosmic-files/blob/d96d48995d49e17f01903ca4d89839eb4a1b1104/src/app.rs#L1704
                    output
                        .send(ClipboardMessage::Error(ClipboardError::Watch(e.into())))
                        .await
                        .unwrap();

                    std::future::pending::<()>().await;
                }
            };
        }
    })
}
