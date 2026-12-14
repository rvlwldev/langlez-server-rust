//! user 메시지 키. 문장은 `i18n/messages_<언어>.properties` 에 있다(Kotlin `member.*` 키를 `user.*` 로 바꿨다).

pub const NOT_FOUND: &str = "user.not-found";
pub const WITHDRAWN: &str = "user.withdrawn";
pub const SUSPENDED: &str = "user.suspended";
pub const EMAIL_REQUIRED: &str = "user.email-required";
pub const INVALID_FCM: &str = "user.invalid-fcm";
pub const INVALID_WITHDRAW_DETAIL: &str = "user.invalid-withdraw-detail";
pub const INVALID_AGREEMENT: &str = "user.invalid-agreement";
pub const TOO_MANY_IDS: &str = "user.too-many-ids";
pub const SELF_SUSPEND: &str = "user.self-suspend";
pub const ADMIN_SUSPEND: &str = "user.admin-suspend";
pub const INVALID_SUSPENSION_REASON: &str = "user.invalid-suspension-reason";
pub const INVALID_SUSPENSION_DAYS: &str = "user.invalid-suspension-days";
pub const ADMIN_ROLE: &str = "user.admin-role";
pub const PREMIUM_REQUIRED: &str = "user.premium-required";
