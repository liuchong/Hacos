pub mod auth_bridge;
pub mod cache;
pub mod cache_ops;
pub mod cards;
pub mod client;
pub mod conversations;
pub mod credentials;
pub mod directory;
pub mod docx;
pub mod emoji;
pub mod media;
pub mod message_parser;
pub mod oauth;
pub mod openapi;
pub mod optimistic_queue;
pub mod outbound;
pub mod pbbp2;
pub mod pool;
pub mod profiles;
pub mod projection;
pub mod reactions;
pub mod sink;
pub mod sync;
pub mod tools;
pub mod webhook;
pub mod ws_bridge;

pub use cache::LarkCacheService;
pub use cards::{
    CardTarget, DEFAULT_STREAM_MIN_INTERVAL_MS, DeliveryReceipt, LarkCardClient,
    StreamingCardController, build_markdown_card, build_pr_review_card, build_status_card,
};
pub use client::{LarkApiClient, LarkError, LarkRegionOrigins, LarkSendResult};
pub use docx::{
    FeishuDocContent, FeishuDocLink, FeishuDocMeta, convert_docx_blocks_to_markdown,
    default_doc_label, extract_feishu_doc_links, fetch_feishu_doc_content, fetch_feishu_doc_meta,
};
pub use oauth::{OAuthTokenStore, StoredLarkCredentials};
pub use optimistic_queue::{OptimisticMessageEntry, OptimisticMessageQueue, OptimisticSendStatus};
pub use pbbp2::{
    ChunkAssembler, PBBP2_METHOD_CONTROL, PBBP2_METHOD_DATA, Pbbp2Frame, Pbbp2Header,
    decode_pbbp2_frame, encode_pbbp2_frame,
};
pub use pool::{
    LarkConnectionConfig, LarkConnectionPool, LarkConnectionSnapshot, LarkConnectionStatus,
    LarkEchoRecorder, LarkEventSink, LarkWsEventEnvelope, normalize_lark_ws_event,
};
pub use sink::LarkDeliverySink;
pub use tools::{LarkOpenApiTool, LarkReadDocxTool, LarkSendCardTool};
pub use webhook::{
    InboundLarkMessage, LarkWebhookConfig, LarkWebhookOutcome, LarkWebhookVerifier,
    compute_lark_signature,
};
pub use ws_bridge::LarkWsBridgeService;
