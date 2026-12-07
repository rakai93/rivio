use proc_macro2::TokenStream;
use quote::quote;
use syn::meta::ParseNestedMeta;
use syn::parse::Result;
use syn::{FnArg, ItemFn, ReturnType};

/// Distinguishes between `#[rivio::main]` and `#[rivio::test]`.
pub enum Kind {
    Main,
    Test,
}

/// Parsed macro attributes (`io_memory`, `entries`, `spin_before_wait`, `test`, `before`).
struct MacroArgs {
    io_memory: Option<syn::LitInt>,
    entries: Option<syn::LitInt>,
    spin_before_wait: Option<syn::LitInt>,
    test_attr: Option<syn::Path>,
    before: Option<syn::Path>,
}

impl MacroArgs {
    fn parse_meta(&mut self, meta: ParseNestedMeta<'_>) -> Result<()> {
        if meta.path.is_ident("io_memory") {
            self.io_memory = Some(meta.value()?.parse()?);
            Ok(())
        } else if meta.path.is_ident("entries") {
            self.entries = Some(meta.value()?.parse()?);
            Ok(())
        } else if meta.path.is_ident("spin_before_wait") {
            self.spin_before_wait = Some(meta.value()?.parse()?);
            Ok(())
        } else if meta.path.is_ident("test") {
            self.test_attr = Some(meta.value()?.parse()?);
            Ok(())
        } else if meta.path.is_ident("before") {
            self.before = Some(meta.value()?.parse()?);
            Ok(())
        } else {
            Err(meta.error(
                "unknown attribute: expected `io_memory`, `entries`, `spin_before_wait`, `test`, or `before`",
            ))
        }
    }

    fn has_builder_args(&self) -> bool {
        self.io_memory.is_some() || self.entries.is_some() || self.spin_before_wait.is_some()
    }
}

/// Main expansion logic shared by both macros.
pub fn expand(attr: TokenStream, item: TokenStream, kind: Kind) -> Result<TokenStream> {
    let args = parse_args(attr)?;
    let func = syn::parse2::<ItemFn>(item)?;

    validate(&func, &kind, &args)?;

    let expanded_body = generate_body(&func, &args);
    let output = generate_function(&func, &kind, &args, expanded_body);

    Ok(output)
}

fn parse_args(attr: TokenStream) -> Result<MacroArgs> {
    let mut args = MacroArgs {
        io_memory: None,
        entries: None,
        spin_before_wait: None,
        test_attr: None,
        before: None,
    };

    if attr.is_empty() {
        return Ok(args);
    }

    let parser = syn::meta::parser(|meta| args.parse_meta(meta));
    syn::parse::Parser::parse2(parser, attr)?;

    Ok(args)
}

fn validate(func: &ItemFn, kind: &Kind, args: &MacroArgs) -> Result<()> {
    if func.sig.asyncness.is_none() {
        let macro_name = match kind {
            Kind::Main => "rivio::main",
            Kind::Test => "rivio::test",
        };
        return Err(syn::Error::new_spanned(
            func.sig.fn_token,
            format!("`#[{macro_name}]` can only be applied to async functions"),
        ));
    }

    if let Kind::Main = kind
        && !func.sig.inputs.is_empty()
        && args.before.is_none()
    {
        return Err(syn::Error::new_spanned(
            &func.sig.inputs,
            "`#[rivio::main]` function cannot accept arguments without a `before` hook",
        ));
    }

    Ok(())
}

fn generate_body(func: &ItemFn, args: &MacroArgs) -> TokenStream {
    let body = &func.block;
    let has_return_type = !matches!(func.sig.output, ReturnType::Default);

    if let Some(before) = &args.before {
        return generate_body_with_before(func, args, before, has_return_type);
    }

    let executor_expr = if args.has_builder_args() {
        let io_memory = args.io_memory.as_ref().map(|n| quote! { .io_memory(#n) });
        let entries = args.entries.as_ref().map(|n| {
            quote! { .with_uring_builder(|b| { b.entries(#n); }) }
        });
        let spin_before_wait = args
            .spin_before_wait
            .as_ref()
            .map(|n| quote! { .spin_before_wait(#n) });

        if has_return_type {
            quote! { rivio::executor::Executor::builder() #io_memory #entries #spin_before_wait .build()? }
        } else {
            quote! {
                rivio::executor::Executor::builder() #io_memory #entries #spin_before_wait
                    .build()
                    .expect("failed to create executor")
            }
        }
    } else if has_return_type {
        quote! { rivio::executor::Executor::new()? }
    } else {
        quote! { rivio::executor::Executor::new().expect("failed to create executor") }
    };

    if has_return_type {
        quote! {
            #executor_expr.block_on(async move #body)?
        }
    } else {
        quote! {
            #executor_expr
                .block_on(async move #body)
                .expect("executor error")
        }
    }
}

fn generate_body_with_before(
    func: &ItemFn,
    args: &MacroArgs,
    before: &syn::Path,
    has_return_type: bool,
) -> TokenStream {
    let body = &func.block;

    let io_memory = args
        .io_memory
        .as_ref()
        .map(|n| quote! { __builder.io_memory(#n); });
    let entries = args.entries.as_ref().map(|n| {
        quote! { __builder.with_uring_builder(|b| { b.entries(#n); }); }
    });
    let spin_before_wait = args
        .spin_before_wait
        .as_ref()
        .map(|n| quote! { __builder.spin_before_wait(#n); });

    // Extract parameter bindings from the function signature
    let param_bindings: Vec<_> = func.sig.inputs.iter().collect();

    let before_call = if param_bindings.is_empty() {
        quote! { #before(&mut __builder); }
    } else {
        // Bind the before function's return to the parameter pattern(s)
        let patterns: Vec<_> = param_bindings
            .iter()
            .map(|arg| match arg {
                syn::FnArg::Typed(pat_type) => {
                    let pat = &pat_type.pat;
                    quote! { #pat }
                }
                syn::FnArg::Receiver(_) => quote! { _ },
            })
            .collect();

        if patterns.len() == 1 {
            let pat = &patterns[0];
            quote! { let #pat = #before(&mut __builder); }
        } else {
            quote! { let (#(#patterns),*) = #before(&mut __builder); }
        }
    };

    if has_return_type {
        quote! {
            let mut __builder = rivio::executor::Executor::builder();
            #io_memory
            #entries
            #spin_before_wait
            #before_call
            __builder.build()?.block_on(async move #body)?
        }
    } else {
        quote! {
            let mut __builder = rivio::executor::Executor::builder();
            #io_memory
            #entries
            #spin_before_wait
            #before_call
            __builder.build()
                .expect("failed to create executor")
                .block_on(async move #body)
                .expect("executor error")
        }
    }
}

fn generate_function(
    func: &ItemFn,
    kind: &Kind,
    args: &MacroArgs,
    body: TokenStream,
) -> TokenStream {
    let attrs = &func.attrs;
    let vis = &func.vis;
    let name = &func.sig.ident;
    let output = &func.sig.output;

    let test_attr = match kind {
        Kind::Main => quote! {},
        Kind::Test => match &args.test_attr {
            Some(path) => quote! { #[#path] },
            None => quote! { #[::core::prelude::v1::test] },
        },
    };

    quote! {
        #(#attrs)*
        #test_attr
        #vis fn #name() #output {
            #body
        }
    }
}

/// Parsed attributes for `#[rivio::pool]`.
struct PoolArgs {
    before: Option<syn::Path>,
    before_pool: Option<syn::Path>,
    num_threads: Option<syn::LitInt>,
    thread_name: Option<syn::LitStr>,
    pin_to_cores: bool,
    shared_sqpoll: Option<syn::Expr>,
}

impl PoolArgs {
    fn parse_meta(&mut self, meta: ParseNestedMeta<'_>) -> Result<()> {
        if meta.path.is_ident("before") {
            self.before = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("before_pool") {
            self.before_pool = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("num_threads") {
            self.num_threads = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("thread_name") {
            self.thread_name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("pin_to_cores") {
            self.pin_to_cores = true;
        } else if meta.path.is_ident("shared_sqpoll") {
            self.shared_sqpoll = Some(meta.value()?.parse()?);
        } else {
            return Err(meta.error(
                "unknown attribute: expected `before`, `before_pool`, \
                 `num_threads`, `thread_name`, `pin_to_cores`, or `shared_sqpoll`",
            ));
        }
        Ok(())
    }
}

/// Expansion logic for `#[rivio::pool]`.
pub fn expand_pool(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let args = parse_pool_args(attr)?;
    let func = syn::parse2::<ItemFn>(item)?;

    validate_pool(&func, &args)?;

    let body = generate_pool_body(&func, &args);

    let attrs = &func.attrs;
    let vis = &func.vis;
    let name = &func.sig.ident;

    Ok(quote! {
        #(#attrs)*
        #vis fn #name() {
            #body
        }
    })
}

fn parse_pool_args(attr: TokenStream) -> Result<PoolArgs> {
    let mut args = PoolArgs {
        before: None,
        before_pool: None,
        num_threads: None,
        thread_name: None,
        pin_to_cores: false,
        shared_sqpoll: None,
    };

    if attr.is_empty() {
        return Ok(args);
    }

    let parser = syn::meta::parser(|meta| args.parse_meta(meta));
    syn::parse::Parser::parse2(parser, attr)?;

    Ok(args)
}

fn validate_pool(func: &ItemFn, args: &PoolArgs) -> Result<()> {
    if func.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            func.sig.fn_token,
            "`#[rivio::pool]` can only be applied to async functions",
        ));
    }

    if !matches!(func.sig.output, ReturnType::Default) {
        return Err(syn::Error::new_spanned(
            &func.sig.output,
            "`#[rivio::pool]` function must return `()`",
        ));
    }

    let param_count = func.sig.inputs.len();

    if args.before_pool.is_none() && param_count > 1 {
        return Err(syn::Error::new_spanned(
            &func.sig.inputs,
            "`#[rivio::pool]` function can only accept a thread index (`usize`) \
             parameter without a `before_pool` hook",
        ));
    }

    if args.before_pool.is_some() && param_count > 2 {
        return Err(syn::Error::new_spanned(
            &func.sig.inputs,
            "`#[rivio::pool]` function accepts at most two parameters: \
             thread index (`usize`) and the `before_pool` hook return value",
        ));
    }

    Ok(())
}

fn generate_pool_body(func: &ItemFn, args: &PoolArgs) -> TokenStream {
    let body = &func.block;

    // Builder configuration from attributes
    let num_threads = args
        .num_threads
        .as_ref()
        .map(|n| quote! { __builder.num_threads(#n); });
    let thread_name = args
        .thread_name
        .as_ref()
        .map(|s| quote! { __builder.thread_name(#s); });
    let pin_to_cores = if args.pin_to_cores {
        Some(quote! { __builder.pin_to_cores(true); })
    } else {
        None
    };
    let before = args
        .before
        .as_ref()
        .map(|path| quote! { __builder.before(#path); });
    let shared_sqpoll = args
        .shared_sqpoll
        .as_ref()
        .map(|expr| quote! { __builder.shared_sqpoll(#expr); });

    let params: Vec<_> = func.sig.inputs.iter().collect();

    // Extract user's parameter patterns
    let thread_index_binding = params.first().and_then(|arg| match arg {
        FnArg::Typed(pat_type) => {
            let pat = &pat_type.pat;
            Some(quote! { let #pat = __thread_index; })
        }
        FnArg::Receiver(_) => None,
    });

    if let Some(before_pool) = &args.before_pool {
        let config_binding = params.get(1).and_then(|arg| match arg {
            FnArg::Typed(pat_type) => {
                let pat = &pat_type.pat;
                Some(quote! { let #pat = __config.clone(); })
            }
            FnArg::Receiver(_) => None,
        });

        let before_pool_call = if params.len() <= 1 && config_binding.is_none() {
            quote! { #before_pool(&mut __builder); }
        } else {
            quote! { let __config = #before_pool(&mut __builder); }
        };

        quote! {
            let mut __builder = rivio::executor::ExecutorPool::builder();
            #num_threads
            #thread_name
            #pin_to_cores
            #before
            #shared_sqpoll
            #before_pool_call
            __builder
                .run(move |__thread_index| {
                    #config_binding
                    async move {
                        #thread_index_binding
                        #body
                    }
                })
                .expect("executor pool failed");
        }
    } else {
        quote! {
            let mut __builder = rivio::executor::ExecutorPool::builder();
            #num_threads
            #thread_name
            #pin_to_cores
            #before
            #shared_sqpoll
            __builder
                .run(|__thread_index| async move {
                    #thread_index_binding
                    #body
                })
                .expect("executor pool failed");
        }
    }
}
