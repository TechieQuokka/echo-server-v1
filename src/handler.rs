use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::accept_async;
use tungstenite::Message as WsMessage;

use crate::message::{display_name, ClientMsg, ServerMsg};
use crate::state::SharedState;

pub async fn handle_connection(stream: TcpStream, state: SharedState) {
    let ws_stream = match accept_async(stream).await {
        Ok(ws) => ws,
        Err(e) => {
            tracing::warn!("WebSocket handshake 실패: {}", e);
            return;
        }
    };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<WsMessage>();

    // ws_tx로 forward하는 별도 task
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    // 첫 메시지: connect만 허용
    let uuid = loop {
        match ws_rx.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                match serde_json::from_str::<ClientMsg>(&text) {
                    Ok(ClientMsg::Connect { uuid, nickname }) => {
                        {
                            let mut s = state.lock().await;
                            s.add_user(uuid.clone(), nickname.clone(), tx.clone());
                            let count = s.user_count();
                            tracing::info!(
                                "[CONNECT] {} 총 유저: {}",
                                display_name(&nickname, &uuid),
                                count
                            );
                        }
                        let msg = ServerMsg::Connected {
                            uuid: uuid.clone(),
                            nickname,
                        };
                        let json = serde_json::to_string(&msg).unwrap();
                        let _ = tx.send(WsMessage::Text(json.into()));
                        break uuid;
                    }
                    Ok(_) => {
                        let err = ServerMsg::Error {
                            message: "첫 메시지는 connect이어야 합니다.".into(),
                        };
                        let _ = tx.send(WsMessage::Text(
                            serde_json::to_string(&err).unwrap().into(),
                        ));
                    }
                    Err(e) => {
                        let err = ServerMsg::Error {
                            message: format!("JSON 파싱 오류: {}", e),
                        };
                        let _ = tx.send(WsMessage::Text(
                            serde_json::to_string(&err).unwrap().into(),
                        ));
                    }
                }
            }
            Some(Ok(WsMessage::Close(_))) | None => return,
            _ => {}
        }
    };

    // 메인 메시지 루프
    while let Some(result) = ws_rx.next().await {
        let text = match result {
            Ok(WsMessage::Text(t)) => t,
            Ok(WsMessage::Close(_)) => break,
            Ok(WsMessage::Ping(data)) => {
                let _ = tx.send(WsMessage::Pong(data));
                continue;
            }
            Err(e) => {
                tracing::warn!("[{}] 연결 오류: {}", &uuid[..8.min(uuid.len())], e);
                break;
            }
            _ => continue,
        };

        let msg = match serde_json::from_str::<ClientMsg>(&text) {
            Ok(m) => m,
            Err(e) => {
                let err = ServerMsg::Error {
                    message: format!("JSON 파싱 오류: {}", e),
                };
                let _ = tx.send(WsMessage::Text(
                    serde_json::to_string(&err).unwrap().into(),
                ));
                continue;
            }
        };

        match msg {
            ClientMsg::Connect { .. } => {
                let err = ServerMsg::Error {
                    message: "이미 등록된 사용자입니다.".into(),
                };
                let _ = tx.send(WsMessage::Text(
                    serde_json::to_string(&err).unwrap().into(),
                ));
            }

            ClientMsg::Join { room } => {
                let mut s = state.lock().await;
                let user_id = s
                    .users
                    .get(&uuid)
                    .map(|u| u.display())
                    .unwrap_or_default();

                match s.join_room(&uuid, &room) {
                    Some(members) => {
                        let member_count = members.len();
                        tracing::info!(
                            "[JOIN] {} → {} (멤버: {}명)",
                            user_id,
                            room,
                            member_count
                        );

                        s.send_to(
                            &uuid,
                            &ServerMsg::Joined {
                                room: room.clone(),
                                members,
                            },
                        );

                        s.broadcast_room(
                            &room,
                            &ServerMsg::UserJoined {
                                display: user_id.clone(),
                                room: room.clone(),
                            },
                            Some(&uuid),
                        );

                        tracing::info!(
                            "[STATE] rooms: {}, users: {}",
                            s.room_count(),
                            s.user_count()
                        );
                    }
                    None => {
                        s.send_to(
                            &uuid,
                            &ServerMsg::Error {
                                message: "room 입장 실패".into(),
                            },
                        );
                    }
                }
            }

            ClientMsg::Leave => {
                let mut s = state.lock().await;
                let (user_id, room_name) = s
                    .users
                    .get(&uuid)
                    .map(|u| (u.display(), u.current_room.clone()))
                    .unwrap_or_default();

                if let Some(room) = room_name {
                    s.remove_from_room(&uuid, &room);

                    tracing::info!("[LEAVE] {} ← {}", user_id, room);

                    s.send_to(&uuid, &ServerMsg::Left { room: room.clone() });

                    s.broadcast_room(
                        &room,
                        &ServerMsg::UserLeft {
                            display: user_id,
                            room: room.clone(),
                        },
                        None,
                    );

                    tracing::info!(
                        "[STATE] rooms: {}, users: {}",
                        s.room_count(),
                        s.user_count()
                    );
                } else {
                    s.send_to(
                        &uuid,
                        &ServerMsg::Error {
                            message: "현재 room에 없습니다.".into(),
                        },
                    );
                }
            }

            ClientMsg::Message { text: content } => {
                let s = state.lock().await;
                let (user_id, room_name) = s
                    .users
                    .get(&uuid)
                    .map(|u| (u.display(), u.current_room.clone()))
                    .unwrap_or_default();

                if let Some(room) = room_name {
                    tracing::info!("[MSG] {} | {}: {}", room, user_id, content);

                    s.broadcast_room(
                        &room,
                        &ServerMsg::Message {
                            from: user_id,
                            room: room.clone(),
                            text: content,
                        },
                        None,
                    );
                } else {
                    s.send_to(
                        &uuid,
                        &ServerMsg::Error {
                            message: "room에 입장 후 메시지를 보낼 수 있습니다.".into(),
                        },
                    );
                }
            }

            ClientMsg::List => {
                let s = state.lock().await;
                let rooms = s.room_names();
                s.send_to(&uuid, &ServerMsg::RoomList { rooms });
            }
        }
    }

    // 연결 종료 처리
    let mut s = state.lock().await;
    let (user_id, room_name) = s
        .users
        .get(&uuid)
        .map(|u| (u.display(), u.current_room.clone()))
        .unwrap_or_else(|| (uuid[..8.min(uuid.len())].to_string(), None));

    tracing::info!(
        "[DISCONNECT] {} room: {}",
        user_id,
        room_name.as_deref().unwrap_or("-")
    );

    if let Some(ref room) = room_name {
        s.broadcast_room(
            room,
            &ServerMsg::UserLeft {
                display: user_id.clone(),
                room: room.clone(),
            },
            Some(&uuid),
        );
    }

    s.remove_user(&uuid);

    tracing::info!(
        "[STATE] rooms: {}, users: {}",
        s.room_count(),
        s.user_count()
    );
}
