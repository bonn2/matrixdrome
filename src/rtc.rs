use anyhow::{Context, Result, bail};
use reqwest::{Client, Url};
use serde::Deserialize;
use serde_json::{Value, json};

const LEGACY_MEMBER_EVENT: &str = "org.matrix.msc3401.call.member";

pub struct MatrixRtcSession {
    http: Client,
    homeserver: Url,
    access_token: String,
    room_id: String,
    user_id: String,
    state_key: String,
    member_event: Value,
    pub livekit_url: String,
    pub livekit_jwt: String,
}

#[derive(Deserialize)]
struct WhoAmI {
    device_id: Option<String>,
}

#[derive(Deserialize)]
struct OpenIdToken {
    access_token: String,
    token_type: String,
    matrix_server_name: String,
}

#[derive(Deserialize)]
struct LiveKitCredentials {
    url: String,
    jwt: String,
}

impl MatrixRtcSession {
    pub async fn join(
        http: Client,
        homeserver: Url,
        access_token: String,
        user_id: &str,
        room_id: &str,
        device_id: Option<&str>,
        service_url_override: Option<&str>,
    ) -> Result<Self> {
        let service_url = match service_url_override {
            Some(url) => Url::parse(url).context("MATRIXRTC_SERVICE_URL must be a valid URL")?,
            None => discover_livekit_service(&http, &homeserver, &access_token).await?,
        };
        let whoami_url = client_endpoint(
            &homeserver,
            &["_matrix", "client", "v3", "account", "whoami"],
        )?;
        let whoami: WhoAmI = http
            .get(whoami_url)
            .bearer_auth(&access_token)
            .send()
            .await
            .context("Matrix whoami request failed while joining call")?
            .error_for_status()
            .context("Matrix rejected the bot access token while joining call")?
            .json()
            .await
            .context("invalid Matrix whoami response while joining call")?;
        let device_id = device_id
            .map(str::to_owned)
            .or(whoami.device_id)
            .context("MATRIX_DEVICE_ID is unset and Matrix whoami returned no device ID")?;

        let state_key = legacy_membership_state_key(user_id, &device_id);
        let member_event = json!({
            "application": "m.call",
            "call_id": "",
            "scope": "m.room",
            "device_id": device_id,
            "membershipID": format!("{user_id}:{device_id}"),
            "expires": 3_600_000,
            "m.call.intent": "m.audio",
            "focus_active": {
                "type": "livekit",
                "focus_selection": "multi_sfu"
            },
            "foci_preferred": [{
                "type": "livekit",
                "livekit_service_url": service_url.as_str()
            }]
        });

        send_state_event(
            &http,
            &homeserver,
            &access_token,
            room_id,
            LEGACY_MEMBER_EVENT,
            &state_key,
            member_event.clone(),
        )
        .await
        .context("failed to publish MatrixRTC call membership")?;

        let session = Self {
            http,
            homeserver,
            access_token,
            room_id: room_id.to_owned(),
            user_id: user_id.to_owned(),
            state_key,
            member_event: member_event.clone(),
            livekit_url: String::new(),
            livekit_jwt: String::new(),
        };

        match session
            .get_livekit_credentials(&service_url, &device_id)
            .await
        {
            Ok(credentials) => Ok(Self {
                livekit_url: credentials.url,
                livekit_jwt: credentials.jwt,
                ..session
            }),
            Err(error) => {
                if let Err(cleanup_error) = session.leave().await {
                    bail!(
                        "{error:#}; additionally failed to clear MatrixRTC membership: {cleanup_error:#}"
                    );
                }
                Err(error).context("failed to obtain LiveKit credentials")
            }
        }
    }

    async fn get_livekit_credentials(
        &self,
        service_url: &Url,
        device_id: &str,
    ) -> Result<LiveKitCredentials> {
        let openid_endpoint = client_endpoint(
            &self.homeserver,
            &[
                "_matrix",
                "client",
                "v3",
                "user",
                &self.user_id,
                "openid",
                "request_token",
            ],
        )?;
        let openid: OpenIdToken = self
            .http
            .post(openid_endpoint)
            .bearer_auth(&self.access_token)
            .send()
            .await
            .context("Matrix OpenID token request failed")?
            .error_for_status()
            .context("Matrix rejected the OpenID token request")?
            .json()
            .await
            .context("invalid Matrix OpenID token response")?;

        let mut endpoint = service_url.clone();
        {
            let mut path = endpoint
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("LiveKit service URL cannot be used as a base URL"))?;
            path.pop_if_empty();
            path.push("sfu");
            path.push("get");
        }

        let response = self
            .http
            .post(endpoint)
            .json(&json!({
                "room": self.room_id,
                "openid_token": {
                    "access_token": openid.access_token,
                    "token_type": openid.token_type,
                    "matrix_server_name": openid.matrix_server_name
                },
                "device_id": device_id
            }))
            .send()
            .await
            .context("LiveKit authorization request failed")?
            .error_for_status()
            .context("LiveKit authorization service rejected the bot")?;
        response
            .json()
            .await
            .context("invalid LiveKit authorization response")
    }

    pub async fn leave(&self) -> Result<()> {
        send_state_event(
            &self.http,
            &self.homeserver,
            &self.access_token,
            &self.room_id,
            LEGACY_MEMBER_EVENT,
            &self.state_key,
            json!({}),
        )
        .await
        .context("failed to leave MatrixRTC call")
    }

    pub async fn renew_membership(&self) -> Result<()> {
        send_state_event(
            &self.http,
            &self.homeserver,
            &self.access_token,
            &self.room_id,
            LEGACY_MEMBER_EVENT,
            &self.state_key,
            self.member_event.clone(),
        )
        .await
        .context("failed to renew MatrixRTC call membership")
    }
}

async fn discover_livekit_service(
    http: &Client,
    homeserver: &Url,
    access_token: &str,
) -> Result<Url> {
    let endpoint = client_endpoint(
        homeserver,
        &["_matrix", "client", "v1", "rtc", "transports"],
    )?;
    let response = http
        .get(endpoint)
        .bearer_auth(access_token)
        .send()
        .await
        .context("MatrixRTC transport discovery request failed")?;
    if !response.status().is_success() {
        bail!(
            "MatrixRTC transport discovery returned HTTP {}",
            response.status()
        );
    }

    let discovery: Value = response
        .json()
        .await
        .context("invalid MatrixRTC transport discovery response")?;
    let transports = discovery
        .get("rtc_transports")
        .or_else(|| discovery.get("transports"))
        .and_then(Value::as_array)
        .context("MatrixRTC discovery response contains no transports")?;
    let service_url = transports
        .iter()
        .find(|transport| {
            matches!(
                transport.get("type").and_then(Value::as_str),
                Some("livekit" | "m.livekit")
            )
        })
        .and_then(|transport| transport.get("livekit_service_url"))
        .and_then(Value::as_str)
        .context("MatrixRTC discovery returned no LiveKit service")?;

    Url::parse(service_url).context("MatrixRTC returned an invalid LiveKit service URL")
}

async fn send_state_event(
    http: &Client,
    homeserver: &Url,
    access_token: &str,
    room_id: &str,
    event_type: &str,
    state_key: &str,
    content: Value,
) -> Result<()> {
    let endpoint = client_endpoint(
        homeserver,
        &[
            "_matrix", "client", "v3", "rooms", room_id, "state", event_type, state_key,
        ],
    )?;
    http.put(endpoint)
        .bearer_auth(access_token)
        .json(&content)
        .send()
        .await
        .context("Matrix state event request failed")?
        .error_for_status()
        .context("Matrix rejected the call membership event")?;
    Ok(())
}

fn client_endpoint(base: &Url, segments: &[&str]) -> Result<Url> {
    let mut endpoint = base.clone();
    {
        let mut path = endpoint
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("homeserver URL cannot be used as a base URL"))?;
        path.pop_if_empty();
        for segment in segments {
            path.push(segment);
        }
    }
    Ok(endpoint)
}

fn legacy_membership_state_key(user_id: &str, device_id: &str) -> String {
    format!("_{user_id}_{device_id}_m.call")
}

#[cfg(test)]
mod tests {
    use super::{client_endpoint, legacy_membership_state_key};
    use reqwest::Url;

    #[test]
    fn creates_legacy_membership_key_with_compatibility_call_id() {
        assert_eq!(
            legacy_membership_state_key("@music:example.org", "DEVICE"),
            "_@music:example.org_DEVICE_m.call"
        );
    }

    #[test]
    fn keeps_matrix_room_ids_in_one_path_segment() {
        let base = Url::parse("https://matrix.example.org").unwrap();
        let endpoint = client_endpoint(
            &base,
            &[
                "_matrix",
                "client",
                "v3",
                "rooms",
                "!room:example.org",
                "state",
            ],
        )
        .unwrap();
        assert!(
            endpoint
                .path_segments()
                .unwrap()
                .any(|segment| segment == "!room:example.org")
        );
    }
}
