use crate::Configuration;
use binary_sv2::Str0255Owned;

#[cfg(test)]
pub(crate) static TOKEN_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub fn pooled_user_identity() -> Str0255Owned {
    Configuration::token()
        .expect("Checked at initialization")
        .try_into()
        .expect("The token must fit in 255 bytes")
}
