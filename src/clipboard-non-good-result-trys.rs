use std::{
    io::Read,
    sync::{
        Arc,
        atomic::{self},
    },
    thread,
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

                                eprintln!("=== DEBUG CLIPBOARD WATCHER ===");
                                eprintln!("Número de pipes MIME recebidos: {}", res.len());

                                // Lista de MIME types que DEVEM SER IGNORADOS (bloqueantes)
                                let ignore_mimes = [
                                    "COMPOUND_TEXT",
                                    "SAVE_TARGETS",
                                    "text/_moz_htmlinfo",
                                    "text/_moz_htmlcontext",
                                    "text/x-moz-url-priv",
                                ];

                                // Filtrar ANTES de processar
                                let mut pipes_to_process = Vec::new();
                                let mut pipes_to_ignore = Vec::new();

                                for (mime_type, pipe) in res {
                                    if ignore_mimes.iter().any(|im| mime_type == *im) {
                                        eprintln!("  🚫 Ignorando MIME bloqueante: {}", mime_type);
                                        pipes_to_ignore.push((mime_type, pipe));
                                    } else {
                                        pipes_to_process.push((mime_type, pipe));
                                    }
                                }

                                let total_to_process = pipes_to_process.len();

                                // Descartar os pipes problemáticos EM PARALELO (não sequencial)
                                if !pipes_to_ignore.is_empty() {
                                    thread::spawn(move || {
                                        for (mime_type, pipe) in pipes_to_ignore {
                                            let _ = pipe; // Apenas drop, sem tentar ler
                                        }
                                    });
                                }

                                eprintln!("  Processando {} pipes", total_to_process);

                                // Processar os pipes restantes SEM criar thread para cada um
                                for (i, (mime_type, mut pipe)) in
                                    pipes_to_process.into_iter().enumerate()
                                {
                                    eprintln!(
                                        "  [{}/{}] Lendo: {}",
                                        i + 1,
                                        total_to_process,
                                        mime_type
                                    );

                                    let mut contents = Vec::new();
                                    let start = std::time::Instant::now();
                                    let mut timed_out = false;

                                    // Ler com buffer e verificação de timeout
                                    let mut buf = [0u8; 4096];

                                    loop {
                                        // Timeout de 30ms por pipe
                                        if start.elapsed() > Duration::from_millis(30) {
                                            eprintln!("    ⏰ TIMEOUT após 30ms");
                                            timed_out = true;
                                            break;
                                        }

                                        match pipe.read(&mut buf) {
                                            Ok(0) => break, // EOF
                                            Ok(n) => {
                                                contents.extend_from_slice(&buf[..n]);

                                                // Limite de tamanho
                                                if contents.len() > 1_000_000 {
                                                    eprintln!(
                                                        "    ⚠️  Muito grande (>1MB), parando"
                                                    );
                                                    break;
                                                }
                                            }
                                            Err(e)
                                                if e.kind() == std::io::ErrorKind::WouldBlock =>
                                            {
                                                // Pausa muito curta
                                                thread::sleep(Duration::from_micros(10));
                                                continue;
                                            }
                                            Err(e) => {
                                                eprintln!("    ❌ Erro: {}", e);
                                                break;
                                            }
                                        }
                                    }

                                    if timed_out {
                                        eprintln!("    ⚠️  Timeout - ignorando pipe");
                                        continue;
                                    }

                                    if contents.is_empty() {
                                        eprintln!("    ❌ Vazio (0 bytes)");
                                    } else {
                                        eprintln!("    ✅ {} bytes", contents.len());

                                        // Mostrar preview para texto
                                        if mime_type.starts_with("text/") {
                                            if let Ok(text) = String::from_utf8(contents.clone()) {
                                                let preview = if text.len() > 50 {
                                                    format!("{}...", &text[..50])
                                                } else {
                                                    text
                                                };
                                                eprintln!("    Preview: '{}'", preview);
                                            }
                                        }

                                        data.insert(mime_type, contents);
                                    }
                                }

                                eprintln!("--- RESUMO ---");
                                eprintln!("Formatos coletados: {}", data.len());
                                eprintln!("===============================");

                                if !data.is_empty() {
                                    let mimes = data
                                        .iter()
                                        .map(|(m, d)| (m.to_string(), d.len()))
                                        .collect_vec();

                                    debug!("send mime types to db: {mimes:?}");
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
