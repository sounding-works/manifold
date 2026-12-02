use proc_macro::TokenStream;

/// No-op derive so `#[mfd(secret)]` / `secret_path` / `not_secret` compile on plugin configs.
#[proc_macro_derive(ManifoldConfig, attributes(mfd))]
pub fn derive_mfd_config(_input: TokenStream) -> TokenStream {
    TokenStream::new()
}
