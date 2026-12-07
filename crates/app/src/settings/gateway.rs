//! Settings > Gateway: run the sign-in browser on kopermail-gateway.

use gpui_kit::component::input::{Input, InputContentType, InputState};
use gpui_kit::component::{h_flex, v_flex};
use gpui_kit::*;

use super::rows::{ROW_INSET, control_row, stacked_field, text_button, toggle_row};
use crate::app_state::AppState;
use crate::gateway_settings::{self, GatewaySettings};
use crate::i18n::tr;
use crate::theme;

pub struct GatewayView {
    app: Entity<AppState>,
    enabled: bool,
    address: Entity<InputState>,
    fingerprint: Entity<InputState>,
    user: Entity<InputState>,
    password: Entity<InputState>,
    busy: bool,
}

impl GatewayView {
    pub fn new(app: Entity<AppState>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let saved = GatewaySettings::load(&app.read(cx).store);
        let field =
            |value: &str, placeholder: &str, window: &mut Window, cx: &mut Context<Self>| {
                let value = value.to_owned();
                let placeholder = placeholder.to_owned();
                cx.new(|cx| {
                    let mut input = InputState::new(window, cx).placeholder(placeholder);
                    input.set_value(value, window, cx);
                    input
                })
            };
        let address = field(&saved.address, "192.168.122.10:9443", window, cx);
        let fingerprint = field(&saved.fingerprint, "AB:CD:…", window, cx);
        let user = field(&saved.user, "", window, cx);
        let password = cx.new(|cx| InputState::new(window, cx));
        password.update(cx, |input, cx| {
            input.toggle_masked(window, cx);
            input.set_placeholder(tr("settings.gateway.password_kept"), window, cx);
        });
        GatewayView {
            app,
            enabled: saved.enabled,
            address,
            fingerprint,
            user,
            password,
            busy: false,
        }
    }

    fn fields(&self, cx: &App) -> GatewaySettings {
        GatewaySettings {
            enabled: self.enabled,
            address: self.address.read(cx).value().to_string(),
            fingerprint: self.fingerprint.read(cx).value().to_string(),
            user: self.user.read(cx).value().to_string(),
        }
    }

    fn notice(&self, text: String, cx: &mut Context<Self>) {
        self.app
            .update(cx, |state, cx| state.raise_notice(text, None, cx));
    }

    /// The typed password, else the one in the keyring.
    async fn password(settings: GatewaySettings, typed: String) -> Option<String> {
        if !typed.is_empty() {
            return Some(typed);
        }
        let loaded = crate::runtime::spawn(async move {
            tokio::task::spawn_blocking(move || gateway_settings::load_password(&settings)).await
        })
        .await;
        match loaded {
            Ok(Ok(Ok(password))) if !password.is_empty() => Some(password),
            _ => None,
        }
    }

    fn test(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let settings = self.fields(cx);
        if let Some(problem) = settings.problem() {
            self.notice(tr(problem), cx);
            return;
        }
        if self.busy {
            return;
        }
        self.busy = true;
        let typed = self.password.read(cx).value().to_string();
        cx.spawn_in(window, async move |view, cx| {
            let result = match Self::password(settings.clone(), typed).await {
                None => Err(tr("settings.gateway.no_password")),
                Some(password) => {
                    let target = settings.target(&password);
                    match crate::runtime::spawn(async move { gateway_client::probe(&target).await })
                        .await
                    {
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(error)) => Err(error.to_string()),
                        Err(error) => Err(error.to_string()),
                    }
                }
            };
            view.update_in(cx, |view, _, cx| {
                view.busy = false;
                let text = match result {
                    Ok(()) => tr("settings.gateway.test_ok"),
                    Err(error) => error,
                };
                view.notice(text, cx);
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    fn save(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let settings = self.fields(cx);
        if settings.enabled
            && let Some(problem) = settings.problem()
        {
            self.notice(tr(problem), cx);
            return;
        }
        if self.busy {
            return;
        }
        self.busy = true;
        let typed = self.password.read(cx).value().to_string();
        let store = self.app.read(cx).store.clone();
        let password_field = self.password.clone();
        cx.spawn_in(window, async move |view, cx| {
            let result = crate::runtime::spawn(async move {
                tokio::task::spawn_blocking(move || {
                    if !typed.is_empty() {
                        gateway_settings::store_password(&settings, &typed)?;
                    } else if settings.enabled
                        && gateway_settings::load_password(&settings).map_or(true, |p| p.is_empty())
                    {
                        return Err(tr("settings.gateway.no_password"));
                    }
                    settings.save(&store)
                })
                .await
            })
            .await;
            view.update_in(cx, |view, window, cx| {
                view.busy = false;
                let text = match result {
                    Ok(Ok(Ok(()))) => {
                        password_field.update(cx, |input, cx| input.set_value("", window, cx));
                        tr("settings.gateway.saved")
                    }
                    Ok(Ok(Err(error))) => error,
                    _ => tr("settings.gateway.save_failed"),
                };
                view.notice(text, cx);
                cx.notify();
            })
            .ok();
        })
        .detach();
    }
}

impl Render for GatewayView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let toggle = cx.entity().clone();
        let test = cx.entity().clone();
        let save = cx.entity().clone();
        v_flex()
            .w_full()
            .gap(px(8.))
            .child(note(tr("settings.gateway.intro")))
            .child(
                toggle_row(
                    "settings-gateway-enabled",
                    tr("settings.gateway.enabled"),
                    tr("settings.gateway.enabled_detail"),
                    theme::text_muted(),
                    self.enabled,
                )
                .on_click(move |_, _, cx| {
                    toggle.update(cx, |view, cx| {
                        view.enabled = !view.enabled;
                        cx.notify();
                    })
                }),
            )
            .child(stacked_field(
                tr("settings.gateway.address"),
                "",
                Input::new(&self.address),
            ))
            .child(stacked_field(
                tr("settings.gateway.fingerprint"),
                tr("settings.gateway.fingerprint_detail"),
                Input::new(&self.fingerprint),
            ))
            .child(stacked_field(
                tr("settings.gateway.user"),
                "",
                Input::new(&self.user),
            ))
            .child(stacked_field(
                tr("settings.gateway.password"),
                "",
                Input::new(&self.password)
                    .content_type(InputContentType::Password)
                    .mask_toggle(),
            ))
            .child(control_row(
                tr("settings.gateway.actions"),
                tr("settings.gateway.restart_note"),
                h_flex()
                    .gap_2()
                    .child(
                        text_button("settings-gateway-test", tr("settings.gateway.test")).on_click(
                            move |_, window, cx| test.update(cx, |view, cx| view.test(window, cx)),
                        ),
                    )
                    .child(
                        text_button("settings-gateway-save", tr("settings.gateway.save")).on_click(
                            move |_, window, cx| save.update(cx, |view, cx| view.save(window, cx)),
                        ),
                    ),
            ))
    }
}

fn note(text: String) -> Div {
    div()
        .w_full()
        .px(px(ROW_INSET))
        .text_size(px(12.))
        .line_height(px(16.))
        .text_color(theme::text_muted())
        .child(text)
}
