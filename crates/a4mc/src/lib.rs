//! A4MC — Adapters for Message Channels: the normalized message-channel contract.
//!
//! Every `a4mc-<channel>` dialect crate lowers one messaging platform
//! onto this vocabulary:
//!
//! * [`update`] — inbound updates: message receipt, edit/delete, member
//!   and reaction events, lowered into one enum, plus the receive-batch
//!   request/response types;
//! * [`send`] — outbound sends carrying an idempotency key, delivery
//!   receipts, and message edit/delete primitive requests;
//! * [`identity`] — external channel identity: who the *platform* says
//!   a user or chat is. It never asserts a host principal — mapping
//!   channel identity to host principals is host policy;
//! * [`mechanism`] / [`descriptor`] — platform receive-mechanism
//!   classification (poll, webhook, socket), the per-adapter support
//!   report, and the unified `ChannelAdapter` primitive surface.
//!   Incomplete support is declared and unsupported primitives fail with
//!   a structured error, never silently;
//! * [`lane`] — the `LanePort` the composing host passes explicitly so a
//!   channel instance can reach local agent work;
//! * [`custody`] — the `CustodyPort` the composing host passes explicitly
//!   so a channel can resolve its bot token. The port only; this crate
//!   never stores secrets, and secret material never appears in serialized
//!   or debug forms.
//!
//! The crate is the boundary layer: serde types and explicitly passed
//! ports. No network code, no custody, no ledgers, no process-wide port
//! registry.

pub mod custody;
pub mod descriptor;
pub mod error;
pub mod identity;
pub mod lane;
pub mod mechanism;
pub mod send;
pub mod update;

pub use custody::{CustodyPort, MAX_SECRET_BYTES, SecretError, SecretToken};
pub use descriptor::{ChannelAdapter, ChannelDescriptor, SendFeature, Support, UpdateKind};
pub use error::{ChannelError, UNSUPPORTED_CAPABILITY_CODE};
pub use identity::{
    ChannelChat, ChannelId, ChannelUser, ChatKind, ExternalChatId, ExternalMessageId,
    ExternalUserId,
};
pub use lane::LanePort;
pub use mechanism::LaneMechanism;
pub use send::{
    MAX_IDEMPOTENCY_KEY_CHARS, MAX_OUTBOUND_TEXT_CHARS, MessageDelete, MessageEdit,
    OutboundMessage, SendReceipt,
};
pub use update::{
    AttachmentRef, ChannelEvent, ContentKind, DeletedMessage, GeoPoint, InboundMessage,
    InboundUpdate, MemberEvent, ReactionEvent, ReceiveBatch, ReceiveRequest, ReplyRef,
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn fixture_value(case: &str) -> String {
        format!("{case}-{}", std::process::id())
    }

    fn sample_message() -> InboundMessage {
        InboundMessage {
            update_cursor: Some("42".into()),
            chat: ChannelChat {
                id: ExternalChatId::from("7"),
                kind: ChatKind::Direct,
                title: None,
            },
            author: ChannelUser {
                id: ExternalUserId::from("9"),
                username: Some("alice".into()),
                display_name: Some("Alice".into()),
            },
            message_id: ExternalMessageId::from("11"),
            thread_id: None,
            sent_at: Some(1_700_000_000),
            edited_at: None,
            content: ContentKind::Text,
            text: Some("hello".into()),
            caption: None,
            attachments: Vec::new(),
            reply_to: None,
            forward_label: None,
            location: None,
            venue_label: None,
            contact_label: None,
            poll_question: None,
        }
    }

    fn fixture_descriptor() -> ChannelDescriptor {
        ChannelDescriptor {
            channel: ChannelId::from("fixture"),
            receive: [(LaneMechanism::Poll, Support::Native)]
                .into_iter()
                .collect(),
            updates: [(UpdateKind::Message, Support::Native)]
                .into_iter()
                .collect(),
            sends: [(SendFeature::Idempotency, Support::Adapted)]
                .into_iter()
                .collect(),
        }
    }

    #[test]
    fn inbound_update_roundtrips() {
        let update = InboundUpdate::Message(sample_message());
        let encoded = serde_json::to_string(&update).unwrap();
        let decoded: InboundUpdate = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, update);
        assert!(encoded.contains("\"kind\":\"message\""));
    }

    #[test]
    fn descriptor_reports_unsupported_honestly() {
        let descriptor = fixture_descriptor();
        assert_eq!(
            descriptor.receive_support(LaneMechanism::Webhook),
            Support::Unsupported
        );
        assert_eq!(
            descriptor.update_support(UpdateKind::Reaction),
            Support::Unsupported
        );
        assert_eq!(
            descriptor.send_support(SendFeature::Idempotency),
            Support::Adapted
        );
        let encoded = serde_json::to_string(&descriptor).unwrap();
        assert!(encoded.contains("\"fixture\""));
    }

    #[test]
    fn outbound_message_validate_bounds() {
        let valid = OutboundMessage::new("7", "hi", "k1");
        valid.validate().unwrap();
        assert!(OutboundMessage::new("", "hi", "k1").validate().is_err());
        assert!(OutboundMessage::new("7", "  ", "k1").validate().is_err());
        assert!(OutboundMessage::new("7", "hi", "  ").validate().is_err());
        assert!(
            OutboundMessage::new("7", "x".repeat(MAX_OUTBOUND_TEXT_CHARS + 1), "k1")
                .validate()
                .is_err()
        );
        assert!(
            OutboundMessage::new("7", "hi", "k".repeat(MAX_IDEMPOTENCY_KEY_CHARS + 1))
                .validate()
                .is_err()
        );
    }

    #[test]
    fn mutation_requests_validate_their_targets() {
        MessageEdit::new("7", "11", "edited").validate().unwrap();
        MessageDelete::new("7", "11").validate().unwrap();
        assert!(MessageEdit::new("", "11", "edited").validate().is_err());
        assert!(MessageEdit::new("7", "", "edited").validate().is_err());
        assert!(MessageEdit::new("7", "11", " ").validate().is_err());
        assert!(MessageDelete::new("", "11").validate().is_err());
        assert!(MessageDelete::new("7", "").validate().is_err());
    }

    #[test]
    fn secret_token_never_shows_bytes() {
        let value = fixture_value("redaction");
        let token = SecretToken::try_from_string(value.clone()).unwrap();
        let debug = format!("{token:?}");
        assert!(debug.contains("[redacted]"));
        assert!(!debug.contains(value.as_str()));
        assert_eq!(token.expose_utf8().unwrap(), value);
        assert!(SecretToken::try_from_bytes(Vec::new()).is_err());
        assert!(SecretToken::try_from_bytes(vec![0u8; MAX_SECRET_BYTES + 1]).is_err());
        let copy = token.copy_for_persistent_read();
        assert_eq!(copy.expose_bytes(), token.expose_bytes());
    }

    #[test]
    fn lane_ports_are_explicit_and_instance_scoped() {
        fn scan() -> Result<Value, ChannelError> {
            Ok(json!({"candidates": []}))
        }
        fn empty(_: &Value) -> Result<Value, ChannelError> {
            Ok(json!({}))
        }
        let make_port = |answer: &'static str| {
            LanePort::new(scan, empty, empty, move |_, _| {
                Ok(json!({"answer": answer}))
            })
        };
        let first = make_port("first");
        let second = make_port("second");
        assert_eq!(
            (first.dispatch.as_ref())("send", &json!({})).unwrap()["answer"],
            json!("first")
        );
        assert_eq!(
            (second.dispatch.as_ref())("send", &json!({})).unwrap()["answer"],
            json!("second")
        );
    }

    struct FixtureCustody {
        token: Option<String>,
    }
    impl CustodyPort for FixtureCustody {
        fn channel_token(&self, channel: &ChannelId) -> Result<Option<SecretToken>, ChannelError> {
            assert_eq!(channel.as_str(), "fixture");
            Ok(self
                .token
                .as_ref()
                .map(|value| SecretToken::try_from_string(value.clone()).unwrap()))
        }
    }

    #[test]
    fn custody_ports_are_explicit_and_instance_scoped() {
        let value = fixture_value("custody");
        let first = FixtureCustody {
            token: Some(value.clone()),
        };
        let second = FixtureCustody { token: None };
        let token = first
            .channel_token(&ChannelId::from("fixture"))
            .unwrap()
            .unwrap();
        assert_eq!(token.expose_utf8().unwrap(), value);
        assert!(
            second
                .channel_token(&ChannelId::from("fixture"))
                .unwrap()
                .is_none()
        );
    }

    struct FixtureAdapter;
    impl ChannelAdapter for FixtureAdapter {
        fn descriptor(&self) -> ChannelDescriptor {
            fixture_descriptor()
        }

        fn send(&self, outbound: &OutboundMessage) -> Result<SendReceipt, ChannelError> {
            outbound.validate()?;
            Ok(SendReceipt {
                idempotency_key: outbound.idempotency_key.clone(),
                message_ids: vec![ExternalMessageId::from("fixture-message")],
            })
        }
    }

    #[test]
    fn unsupported_primitives_return_structured_errors() {
        let adapter = FixtureAdapter;
        let edit_error = adapter
            .edit_message(&MessageEdit::new("7", "11", "edited"))
            .unwrap_err();
        assert_eq!(edit_error.code, UNSUPPORTED_CAPABILITY_CODE);
        assert!(edit_error.is_unsupported_capability());
        assert!(edit_error.message.contains("message_edit"));

        let delete_error = adapter
            .delete_message(&MessageDelete::new("7", "11"))
            .unwrap_err();
        assert_eq!(delete_error.code, UNSUPPORTED_CAPABILITY_CODE);
        assert!(delete_error.message.contains("message_delete"));

        let receive_error = adapter.receive(&ReceiveRequest::new(None, 0)).unwrap_err();
        assert_eq!(receive_error.code, UNSUPPORTED_CAPABILITY_CODE);
        assert!(receive_error.message.contains("receive"));

        let encoded = serde_json::to_value(&edit_error).unwrap();
        assert_eq!(encoded["code"], json!(UNSUPPORTED_CAPABILITY_CODE));
    }

    #[test]
    fn channel_event_carries_channel_id() {
        let event = ChannelEvent {
            channel: ChannelId::from("fixture"),
            update: InboundUpdate::MemberJoined(MemberEvent {
                update_cursor: Some("1".into()),
                chat_id: ExternalChatId::from("2"),
                user: ChannelUser {
                    id: ExternalUserId::from("3"),
                    username: None,
                    display_name: None,
                },
                at: Some(9),
            }),
        };
        let encoded = serde_json::to_value(&event).unwrap();
        assert_eq!(encoded["channel"], json!("fixture"));
        assert_eq!(encoded["update"]["kind"], json!("memberJoined"));
    }
}
