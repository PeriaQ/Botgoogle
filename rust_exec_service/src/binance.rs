use hmac::{Hmac, Mac};
use reqwest::{Client, Method, RequestBuilder};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone)]
pub struct BinanceClient {
    client: Client,
    api_key: String,
    api_secret: String,
    base_url: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaceOrderRequest<'a> {
    pub symbol: &'a str,
    pub side: &'a str,
    #[serde(rename = "positionSide", skip_serializing_if = "Option::is_none")]
    pub position_side: Option<&'a str>,
    #[serde(rename = "type")]
    pub order_type: &'a str,
    pub quantity: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_client_order_id: Option<&'a str>,
    pub timestamp: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<f64>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct PlaceOrderResponse {
    pub order_id: i64,
    pub symbol: String,
    pub status: String,
    pub client_order_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelOrderRequest<'a> {
    pub symbol: &'a str,
    pub orig_client_order_id: Option<&'a str>,
    pub order_id: Option<i64>,
    pub timestamp: u64,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct CancelOrderResponse {
    pub order_id: i64,
    pub symbol: String,
    pub status: String,
    pub client_order_id: String,
}

#[derive(Deserialize, Debug)]
pub struct BinanceError {
    pub code: i64,
    pub msg: String,
}

impl BinanceClient {
    pub fn new(api_key: String, api_secret: String, base_url: String) -> Self {
        Self {
            client: Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(8))
                .build()
                .expect("Failed to build Binance HTTP client"),
            api_key,
            api_secret,
            base_url,
        }
    }

    fn current_timestamp() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    fn sign(&self, query_string: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(self.api_secret.as_bytes())
            .expect("HMAC can take key of any size");
        mac.update(query_string.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    async fn send_signed_request<R, T>(&self, method: Method, endpoint: &str, payload: &R) -> Result<T, String>
    where
        R: Serialize,
        T: for<'de> Deserialize<'de>,
    {
        let url = format!("{}{}", self.base_url, endpoint);
        
        let mut query_string = serde_urlencoded::to_string(payload)
            .map_err(|e| format!("Failed to serialize query: {}", e))?;
            
        let signature = self.sign(&query_string);
        query_string.push_str(&format!("&signature={}", signature));

        let full_url = format!("{}?{}", url, query_string);

        let req = self.client.request(method, full_url)
            .header("X-MBX-APIKEY", &self.api_key);

        let resp = req.send().await.map_err(|e| format!("HTTP request failed: {}", e))?;
        
        let status = resp.status();
        let body = resp.text().await.map_err(|e| format!("Failed to read body: {}", e))?;

        if status.is_success() {
            let data: T = serde_json::from_str(&body)
                .map_err(|e| format!("Failed to parse response: {} | body: {}", e, body))?;
            Ok(data)
        } else {
            let api_err: BinanceError = serde_json::from_str(&body)
                .unwrap_or(BinanceError { code: -1, msg: body });
            Err(format!("Binance API Error {}: {}", api_err.code, api_err.msg))
        }
    }

    pub async fn place_order(&self, req: &mut PlaceOrderRequest<'_>) -> Result<PlaceOrderResponse, String> {
        req.timestamp = Self::current_timestamp();
        self.send_signed_request(Method::POST, "/fapi/v1/order", req).await
    }

    pub async fn cancel_order(&self, req: &mut CancelOrderRequest<'_>) -> Result<CancelOrderResponse, String> {
        req.timestamp = Self::current_timestamp();
        self.send_signed_request(Method::DELETE, "/fapi/v1/order", req).await
    }
}
