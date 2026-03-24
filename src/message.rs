use serde::{Deserialize, Serialize};

/// Client → Server 메시지
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    /// 첫 메시지: 사용자 등록
    Connect {
        uuid: String,
        nickname: String,
    },
    /// room 입장 (없으면 자동 생성)
    Join {
        room: String,
    },
    /// 현재 room 퇴장
    Leave,
    /// 현재 room에 메시지 전송
    Message {
        text: String,
    },
    /// 활성 room 목록 요청
    List,
}

/// Server → Client 메시지
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    /// 등록 확인
    Connected {
        uuid: String,
        nickname: String,
    },
    /// room 입장 확인 + 현재 멤버 목록
    Joined {
        room: String,
        members: Vec<MemberInfo>,
    },
    /// room 퇴장 확인
    Left {
        room: String,
    },
    /// 채팅 메시지 relay
    Message {
        from: String,   // "nickname(uuid_short)"
        room: String,
        text: String,
    },
    /// 다른 유저 입장 알림
    UserJoined {
        display: String, // "nickname(uuid_short)"
        room: String,
    },
    /// 다른 유저 퇴장 알림
    UserLeft {
        display: String,
        room: String,
    },
    /// 활성 room 목록
    RoomList {
        rooms: Vec<String>,
    },
    /// 오류 응답
    Error {
        message: String,
    },
}

#[derive(Debug, Serialize, Clone)]
pub struct MemberInfo {
    pub uuid: String,
    pub nickname: String,
}

/// UUID 앞 8자리 단축 표시
pub fn short_uuid(uuid: &str) -> &str {
    &uuid[..uuid.len().min(8)]
}

/// "nickname(uuid_short)" 형태로 표시 문자열 생성
pub fn display_name(nickname: &str, uuid: &str) -> String {
    format!("{}({})", nickname, short_uuid(uuid))
}
