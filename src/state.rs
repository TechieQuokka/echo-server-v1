use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tungstenite::Message as WsMessage;

use crate::message::{display_name, MemberInfo, ServerMsg};

pub type Tx = mpsc::UnboundedSender<WsMessage>;
pub type SharedState = Arc<Mutex<ServerState>>;

pub struct User {
    pub uuid: String,
    pub nickname: String,
    pub current_room: Option<String>,
    pub tx: Tx,
}

impl User {
    pub fn display(&self) -> String {
        display_name(&self.nickname, &self.uuid)
    }
}

pub struct Room {
    pub members: HashSet<String>, // uuid set
}

#[derive(Default)]
pub struct ServerState {
    pub users: HashMap<String, User>,  // uuid → User
    pub rooms: HashMap<String, Room>,  // room_name → Room
}

impl ServerState {
    pub fn add_user(&mut self, uuid: String, nickname: String, tx: Tx) {
        self.users.insert(
            uuid.clone(),
            User {
                uuid,
                nickname,
                current_room: None,
                tx,
            },
        );
    }

    pub fn remove_user(&mut self, uuid: &str) -> Option<String> {
        if let Some(user) = self.users.remove(uuid) {
            let room = user.current_room.clone();
            if let Some(ref room_name) = room {
                self.remove_from_room(uuid, room_name);
            }
            return room;
        }
        None
    }

    /// room에 유저를 추가. 없으면 room 생성.
    /// 성공 시 현재 room 멤버 목록 반환.
    pub fn join_room(&mut self, uuid: &str, room_name: &str) -> Option<Vec<MemberInfo>> {
        // 기존 room에서 먼저 퇴장
        if let Some(user) = self.users.get(uuid) {
            if let Some(prev) = user.current_room.clone() {
                if prev != room_name {
                    self.remove_from_room(uuid, &prev);
                }
            }
        }

        let room = self
            .rooms
            .entry(room_name.to_string())
            .or_insert_with(|| Room {
                members: HashSet::new(),
            });
        room.members.insert(uuid.to_string());

        if let Some(user) = self.users.get_mut(uuid) {
            user.current_room = Some(room_name.to_string());
        }

        // 멤버 목록 수집
        let members: Vec<MemberInfo> = self
            .rooms
            .get(room_name)?
            .members
            .iter()
            .filter_map(|uid| {
                self.users.get(uid).map(|u| MemberInfo {
                    uuid: u.uuid.clone(),
                    nickname: u.nickname.clone(),
                })
            })
            .collect();

        Some(members)
    }

    /// room에서 유저 제거. room이 비면 삭제.
    pub fn remove_from_room(&mut self, uuid: &str, room_name: &str) {
        if let Some(room) = self.rooms.get_mut(room_name) {
            room.members.remove(uuid);
            if room.members.is_empty() {
                self.rooms.remove(room_name);
            }
        }
        if let Some(user) = self.users.get_mut(uuid) {
            if user.current_room.as_deref() == Some(room_name) {
                user.current_room = None;
            }
        }
    }

    /// room의 모든 멤버에게 메시지 전송 (발신자 제외 가능)
    pub fn broadcast_room(&self, room_name: &str, msg: &ServerMsg, exclude: Option<&str>) {
        let json = match serde_json::to_string(msg) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("broadcast serialize error: {}", e);
                return;
            }
        };

        if let Some(room) = self.rooms.get(room_name) {
            for uid in &room.members {
                if exclude == Some(uid.as_str()) {
                    continue;
                }
                if let Some(user) = self.users.get(uid) {
                    let _ = user.tx.send(WsMessage::Text(json.clone().into()));
                }
            }
        }
    }

    /// 특정 유저에게 메시지 전송
    pub fn send_to(&self, uuid: &str, msg: &ServerMsg) {
        let json = match serde_json::to_string(msg) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("send_to serialize error: {}", e);
                return;
            }
        };
        if let Some(user) = self.users.get(uuid) {
            let _ = user.tx.send(WsMessage::Text(json.into()));
        }
    }

    pub fn room_names(&self) -> Vec<String> {
        self.rooms.keys().cloned().collect()
    }

    pub fn user_count(&self) -> usize {
        self.users.len()
    }

    pub fn room_count(&self) -> usize {
        self.rooms.len()
    }
}
