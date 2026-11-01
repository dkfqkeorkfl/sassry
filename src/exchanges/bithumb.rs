use std::collections::HashMap;
use std::collections::HashSet;

use std::sync::Arc;

use super::super::exchange::*;
use super::super::webserver::websocket::*;
use cassry::tokio::sync::RwLock;
use cassry::{float, secrecy::ExposeSecret, *};

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use futures::future;
use rust_decimal::Decimal;
use serde_json::*;

#[derive(Debug)]
pub struct RestAPI {
    pp_kind_krw: PrecisionKind,
    specific_pp_precision: HashMap<String, PrecisionKind>,
    specific_ap_precision: HashMap<String, PrecisionKind>,
}

impl Default for RestAPI {
    fn default() -> Self {
        let ranges = vec![
            TickRange(
                float::to_decimal("0").unwrap(),
                float::to_decimal("0.0001").unwrap(),
            ),
            TickRange(
                float::to_decimal("1").unwrap(),
                float::to_decimal("0.001").unwrap(),
            ),
            TickRange(
                float::to_decimal("10").unwrap(),
                float::to_decimal("0.01").unwrap(),
            ),
            TickRange(
                float::to_decimal("100").unwrap(),
                float::to_decimal("1").unwrap(),
            ),
            TickRange(
                float::to_decimal("5000").unwrap(),
                float::to_decimal("5").unwrap(),
            ),
            TickRange(
                float::to_decimal("10000").unwrap(),
                float::to_decimal("10").unwrap(),
            ),
            TickRange(
                float::to_decimal("50000").unwrap(),
                float::to_decimal("50").unwrap(),
            ),
            TickRange(
                float::to_decimal("100000").unwrap(),
                float::to_decimal("100").unwrap(),
            ),
            TickRange(
                float::to_decimal("500000").unwrap(),
                float::to_decimal("500").unwrap(),
            ),
            TickRange(
                float::to_decimal("1000000").unwrap(),
                float::to_decimal("1000").unwrap(),
            ),
        ];

        let mut specific_pp_precision = HashMap::new();
        specific_pp_precision.insert("USDT-BTC".to_string(), float::to_decimal("0.01").unwrap());
        specific_pp_precision.insert("USDT-ETH".to_string(), float::to_decimal("0.01").unwrap());
        specific_pp_precision.insert("USDT-SOL".to_string(), float::to_decimal("0.01").unwrap());
        specific_pp_precision.insert("USDT-XRP".to_string(), float::to_decimal("0.0001").unwrap());
        specific_pp_precision.insert(
            "USDT-USDC".to_string(),
            float::to_decimal("0.0001").unwrap(),
        );
        specific_pp_precision.insert("USDT-TRX".to_string(), float::to_decimal("0.0001").unwrap());
        specific_pp_precision.insert(
            "USDT-DOGE".to_string(),
            float::to_decimal("0.00001").unwrap(),
        );
        specific_pp_precision.insert("USDT-WLD".to_string(), float::to_decimal("0.001").unwrap());
        let specific_pp_precision = specific_pp_precision
            .iter()
            .map(|(symbol, precision)| (symbol.to_string(), PrecisionKind::Tick(precision.clone())))
            .collect::<HashMap<_, _>>();

        let mut specific_ap_precision = HashMap::new();
        specific_ap_precision.insert(
            "USDT-BTC".to_string(),
            float::to_decimal("0.000001").unwrap(),
        );
        specific_ap_precision.insert("USDT-ETH".to_string(), float::to_decimal("0.0001").unwrap());
        specific_ap_precision.insert("USDT-SOL".to_string(), float::to_decimal("0.001").unwrap());
        specific_ap_precision.insert("USDT-XRP".to_string(), float::to_decimal("0.1").unwrap());
        specific_ap_precision.insert("USDT-USDC".to_string(), float::to_decimal("0.001").unwrap());
        specific_ap_precision.insert("USDT-TRX".to_string(), float::to_decimal("1").unwrap());
        specific_ap_precision.insert("USDT-DOGE".to_string(), float::to_decimal("1").unwrap());
        specific_ap_precision.insert("USDT-WLD".to_string(), float::to_decimal("0.1").unwrap());
        specific_ap_precision.insert(
            "BTC-XRP".to_string(),
            float::to_decimal("0.0000001").unwrap(),
        );
        let specific_ap_precision = specific_ap_precision
            .iter()
            .map(|(symbol, precision)| (symbol.to_string(), PrecisionKind::Tick(precision.clone())))
            .collect::<HashMap<_, _>>();

        RestAPI {
            pp_kind_krw: PrecisionKind::RangeTick(ranges.into()),
            specific_ap_precision: specific_ap_precision,
            specific_pp_precision: specific_pp_precision,
        }
    }
}
impl RestAPI {
    pub fn orderstate_tostring(s: &OrderState) -> &'static str {
        match s {
            OrderState::Opened => "wait",
            OrderState::Filled => "done",
            OrderState::Cancelled => "cancel",
            _ => "wait",
        }
    }

    pub fn parse_order(ptime: PacketTime, json: serde_json::Value) -> anyhow::Result<OrderPtr> {
        // 공식 문서: uuid - 주문의 고유 아이디
        let order_id = json["uuid"].as_str().ok_or(anyhowln!("invalid uuid"))?;
        let side = if "bid" == json["side"].as_str().ok_or(anyhowln!("invalid side"))? {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };

        // 공식 문서: ord_type - 주문 방식 ("limit" 등)
        let okind = match json["ord_type"]
            .as_str()
            .ok_or(anyhowln!("invalid ord_type"))?
        {
            "limit" => OrderKind::Limit,
            _ => OrderKind::Limit, // 기본값
        };

        // 공식 문서: price - 주문 당시 화폐 가격 (NumberString)
        let price = float::to_decimal_with_json(&json["price"])?;
        // 공식 문서: state - 주문 상태 ("wait", "done", "cancel" 등)
        let mut state = match json["state"].as_str().ok_or(anyhowln!("invalid state"))? {
            "wait" => OrderState::Opened,
            "done" => OrderState::Filled,
            "cancel" => OrderState::Cancelled,
            _ => return Err(anyhowln!("unknown state")),
        };

        // 공식 문서: created_at - 주문 생성 시간 (DateString)
        let created_at = json["created_at"]
            .as_str()
            .ok_or(anyhowln!("invalid created_at"))
            .and_then(|s| {
                chrono::DateTime::parse_from_rfc3339(s)
                    .map_err(|e| anyhowln!("invalid created_at: {}", e))
            })?;

        // 공식 문서: volume - 사용자가 입력한 주문 양 (NumberString)
        let amount = float::to_decimal_with_json(&json["volume"])?;

        // 공식 문서: executed_volume - 체결된 양 (NumberString)
        let executed_volume =
            float::to_decimal_with_json(&json["executed_volume"]).unwrap_or(Decimal::ZERO);
        let (avg, proceed) = if executed_volume != Decimal::ZERO {
            if state == OrderState::Opened {
                state = OrderState::PartiallyFilled;
            }

            let weight = json["trades"]
                .as_array()
                .ok_or(anyhowln!("invalid trades"))?
                .iter()
                .fold(Decimal::ZERO, |acc, item| {
                    let price =
                        float::to_decimal_with_json(&item["price"]).unwrap_or(Decimal::ZERO);
                    let quantity =
                        float::to_decimal_with_json(&item["volume"]).unwrap_or(Decimal::ZERO);
                    acc + price * quantity
                });
            (
                weight / executed_volume,
                CurrencyPair::new_base(executed_volume),
            )
        } else {
            (Decimal::ZERO, CurrencyPair::default())
        };

        // fee 정보 계산 (paid_fee 사용)
        let paid_fee = float::to_decimal_with_json(&json["paid_fee"]).unwrap_or(Decimal::ZERO);
        let fee = if paid_fee != Decimal::ZERO {
            if side == OrderSide::Buy {
                CurrencyPair::new_quote(paid_fee)
            } else {
                CurrencyPair::new_base(paid_fee)
            }
        } else {
            CurrencyPair::default()
        };

        let order = Order {
            ptime: ptime,
            oid: order_id.to_string(),
            cid: Default::default(),

            kind: okind,
            price: price,
            amount: amount,
            side: side,

            fee: fee,
            state: state,
            avg: avg,
            proceed,
            is_postonly: false,
            is_reduce: false,
            created: created_at.with_timezone(&Utc),
            updated: Utc::now(),

            detail: json,
        };

        Ok(Arc::new(order))
    }

    pub fn make_jwt(
        key: &Arc<ExchangeKey>,
        body: &serde_json::Value,
    ) -> anyhow::Result<(String, String)> {
        let nonce = uuid::Uuid::new_v4().to_string();
        let timestamp = Utc::now().timestamp_millis();

        let (querystring, payload) = if body.is_null() {
            let payload = json!({
                "nonce" : nonce,
                "timestamp": timestamp,
                "access_key" : key.key.expose_secret().to_string(),
            });
            (Default::default(), payload)
        } else {
            let querystring =
                json::urlencode_for_sign(body.as_object().ok_or(anyhowln!("invalid body"))?)?;

            let query_hash = ring::digest::digest(&ring::digest::SHA512, querystring.as_bytes());
            let payload = json!({
                "nonce" : nonce,
                "timestamp": timestamp,
                "access_key" : key.key.expose_secret().to_string(),
                "query_hash" : hex::encode(query_hash.as_ref()),
                "query_hash_alg" : "SHA512",
            });

            (querystring, payload)
        };

        let token = jsonwebtoken::encode(
            &Default::default(),
            &payload,
            &jsonwebtoken::EncodingKey::from_secret(key.secret.expose_secret().as_bytes()),
        )?;

        Ok((querystring, token))
    }
}

#[async_trait]
impl exchange::RestApiTrait for RestAPI {
    fn support_amend(&self, _context: &ExchangeContextPtr) -> bool {
        false
    }

    async fn request_order_amend(
        &self,
        _context: &ExchangeContextPtr,
        _market: &MarketPtr,
        _params: &[(OrderPtr, AmendParam)],
    ) -> anyhow::Result<OrderResult> {
        Err(anyhowln!("Bithumb does not support order amendment"))
    }

    async fn request_order_cancel(
        &self,
        context: &ExchangeContextPtr,
        params: &OrderSet,
    ) -> anyhow::Result<OrderResult> {
        let bodies = future::join_all(params.get_datas().keys().map(|oid| {
            let body = json!({
                "order_id": oid,
            });

            let readable = &(*self);
            async move {
                let result = readable
                    .request(
                        context,
                        exchange::RequestParam::new_mpb(reqwest::Method::DELETE, "/v2/order", body),
                    )
                    .await;
                (oid.clone(), result)
            }
        }))
        .await;

        let mut ret = OrderResult::new(
            util::datetime_epoch_first().into(),
            params.get_market().clone(),
        );
        for (oid, result) in bodies {
            match result {
                Ok((_root, ptime)) => {
                    let order = params
                        .get_datas()
                        .get(&oid)
                        .ok_or(anyhowln!("Data for the canceled order cannot be found."))?;

                    let mut new_order = order.as_ref().clone();
                    new_order.state = OrderState::Canceling(ptime.recvtime.clone());
                    new_order.ptime = ptime;
                    ret.success.insert_raw(new_order);
                }
                Err(e) => {
                    ret.errors.insert(oid, e);
                }
            }
        }
        Ok(ret)
    }

    async fn request_order_submit(
        &self,
        context: &ExchangeContextPtr,
        market: &MarketPtr,
        params: &[OrderParam],
    ) -> anyhow::Result<OrderResult> {
        // 고빈도 트레이딩 최적화: split 결과 캐싱 또는 직접 파싱
        let bodies = future::join_all(params.iter().map(|param| {
            let side = if param.side.is_buy() { "bid" } else { "ask" };
            let body = json!({
                "market": market.market_id.symbol(),
                "side": side,
                "order_type": "limit",
                "price": param.price.to_string(),
                "volume": param.amount.to_string(),
            });

            let readable = &(*self);
            async move {
                readable
                    .request(
                        context,
                        exchange::RequestParam::new_mpb(reqwest::Method::POST, "/v2/orders", body),
                    )
                    .await
            }
        }))
        .await;

        let mut ret = OrderResult::new(
            util::datetime_epoch_first().into(),
            MarketVal::Pointer(market.clone()),
        );

        for (i, result) in bodies.into_iter().enumerate() {
            let param = &params[i];
            match result {
                Ok((root, ptime)) => {
                    let oid = root["order_id"]
                        .as_str()
                        .ok_or(anyhowln!("invalid uuid in response"))?
                        .to_string();

                    let created_at = root["created_at"]
                        .as_str()
                        .ok_or(anyhowln!("invalid created_at"))
                        .and_then(|s| {
                            chrono::DateTime::parse_from_rfc3339(s)
                                .map_err(|e| anyhowln!("invalid created_at: {}", e))
                        })?;
                    let created_at = created_at.with_timezone(&Utc);

                    let mut order = Order::from_order_param(param);
                    order.oid = oid;
                    order.state = OrderState::Ordering(created_at.clone());
                    order.detail = root;
                    order.ptime = ptime;
                    order.created = created_at;
                    ret.success.insert_raw(order);
                }
                Err(e) => {
                    let text = e.to_string();
                    let re = regex::Regex::new(r"제출된 주문ID: \[(.*?)\]").unwrap();
                    if let Some(caps) = re.captures(&text) {
                        cassry::error!("[bithumb] Forced cancellation : {}", text);
                        let mut os = OrderSet::new(
                            util::datetime_epoch_first().into(),
                            MarketVal::Pointer(market.clone()),
                        );

                        for order_id in caps[1].split(",") {
                            let mut order = Order::from_order_param(param);
                            order.oid = order_id.to_string();
                            os.insert_raw(order);
                        }

                        self.request_order_cancel(context, &os).await?;
                    }

                    ret.errors.insert(i.to_string(), e);
                }
            }
        }
        Ok(ret)
    }

    async fn request_order_query(
        &self,
        context: &ExchangeContextPtr,
        params: &OrderSet,
    ) -> anyhow::Result<OrderResult> {
        let bodies = future::join_all(params.get_datas().keys().map(|oid| {
            let body = json!({
                "uuid": oid,
            });
            let readable = &(*self);
            async move {
                let result = readable
                    .request(
                        context,
                        exchange::RequestParam::new_mpb(reqwest::Method::GET, "/v1/order", body),
                    )
                    .await;
                (oid, result)
            }
        }))
        .await;
        // 빗썸은 개별 주문 조회를 지원하지 않으므로 주문 리스트를 조회

        let mut ret = OrderResult::new(
            util::datetime_epoch_first().into(),
            params.get_market().clone(),
        );
        for (oid, result) in bodies {
            match result {
                Ok((value, ptime)) => {
                    let order = RestAPI::parse_order(ptime.clone(), value)?;
                    ret.success.insert(order);
                }
                Err(e) => {
                    ret.errors.insert(oid.clone(), e);
                }
            }
        }

        Ok(ret)
    }

    async fn request_order_opened(
        &self,
        context: &ExchangeContextPtr,
        market: &MarketPtr,
    ) -> anyhow::Result<OrderSet> {
        // 고빈도 트레이딩 최적화: split 결과 캐싱 또는 직접 파싱
        let symbol = market.market_id.symbol();
        let (order_currency, payment_currency) = if let Some(pos) = symbol.find('_') {
            (&symbol[..pos], &symbol[pos + 1..])
        } else {
            return Err(anyhowln!("invalid symbol format for bithumb: {}", symbol));
        };

        let body = json!({
            "endpoint": "/info/orders",
            "order_currency": order_currency,
            "payment_currency": payment_currency,
        });

        let (_, ptime) = self
            .request(
                context,
                exchange::RequestParam::new_mpb(reqwest::Method::POST, "/info/orders", body),
            )
            .await?;

        let ret = OrderSet::new(ptime, MarketVal::Pointer(market.clone()));
        Ok(ret)
    }

    async fn request_order_search(
        &self,
        context: &ExchangeContextPtr,
        market: &MarketPtr,
        _param: &OrdSerachParam,
    ) -> anyhow::Result<OrderSet> {
        // 고빈도 트레이딩 최적화: split 결과 캐싱 또는 직접 파싱
        let symbol = market.market_id.symbol();
        let (order_currency, payment_currency) = if let Some(pos) = symbol.find('_') {
            (&symbol[..pos], &symbol[pos + 1..])
        } else {
            return Err(anyhowln!("invalid symbol format for bithumb: {}", symbol));
        };

        let body = json!({
            "endpoint": "/info/orders",
            "order_currency": order_currency,
            "payment_currency": payment_currency,
        });

        // 빗썸은 페이징을 지원하지 않으므로 page 파라미터는 무시
        // state 필터링은 클라이언트 측에서 처리

        let (_, ptime) = self
            .request(
                context,
                exchange::RequestParam::new_mpb(reqwest::Method::POST, "/info/orders", body),
            )
            .await?;

        let ret = OrderSet::new(ptime, MarketVal::Pointer(market.clone()));
        Ok(ret)
    }

    async fn request_orderbook(
        &self,
        context: &ExchangeContextPtr,
        market: &MarketPtr,
        _quantity: SubscribeQuantity,
    ) -> anyhow::Result<OrderBook> {
        // 고빈도 트레이딩 최적화: split 결과 캐싱 또는 직접 파싱
        let (mut root, packettime) = self
            .request(
                context,
                exchange::RequestParam::new_mpb(
                    reqwest::Method::GET,
                    "/v1/orderbook",
                    json!({ "markets": market.market_id.symbol() }),
                ),
            )
            .await?;

        let root = root
            .as_array_mut()
            .and_then(|v| v.get_mut(0))
            .ok_or(anyhowln!("invalid response format"))?;

        let time = root["timestamp"]
            .as_i64()
            .and_then(|s| Utc.timestamp_millis_opt(s).single())
            .ok_or(anyhowln!("invalid timestamp"))?;
        let mut orderbook = OrderBook::new(packettime, MarketVal::Pointer(market.clone()), time);
        for item in root["orderbook_units"]
            .as_array()
            .ok_or(anyhowln!("invalid orderbook_units"))?
        {
            let obj = item.as_object().ok_or(anyhowln!("invalid object"))?;
            if let Some(sz) = obj
                .get("ask_size")
                .map(|v| v.to_string())
                .filter(|sz| *sz != "0")
            {
                orderbook.ask.push(Arc::new((
                    LazyDecimal::from(obj["ask_price"].to_string()),
                    LazyDecimal::from(sz),
                )));
            }

            if let Some(sz) = obj
                .get("bid_size")
                .map(|v| v.to_string())
                .filter(|sz| *sz != "0")
            {
                orderbook.bid.push(Arc::new((
                    LazyDecimal::from(obj["bid_price"].to_string()),
                    LazyDecimal::from(sz),
                )));
            }
        }

        orderbook.detail = root.clone();
        Ok(orderbook)
    }

    async fn request_position(
        &self,
        _context: &ExchangeContextPtr,
        _market: &MarketPtr,
    ) -> anyhow::Result<HashMap<MarketID, PositionSet>> {
        // 빗썸은 현물 거래만 지원하므로 포지션 없음
        Ok(HashMap::new())
    }

    async fn request_wallet(
        &self,
        context: &ExchangeContextPtr,
        _: &str,
    ) -> anyhow::Result<DataSet<Asset>> {
        let (packet, ptime) = self
            .request(
                context,
                exchange::RequestParam::new_mp(reqwest::Method::GET, "/v1/accounts"),
            )
            .await?;

        let mut assets = DataSet::<Asset>::new(ptime, UpdateType::Snapshot);
        for item in packet
            .as_array()
            .ok_or(anyhowln!("invalid response format"))?
        {
            let currency = item["currency"]
                .as_str()
                .ok_or(anyhowln!("invalid currency"))?;
            let total = float::to_decimal_with_json(&item["balance"])?;
            let locked = float::to_decimal_with_json(&item["locked"])?;

            let asset = Asset {
                ptime: assets.get_packet_time().clone(),
                updated: assets.get_packet_time().recvtime.clone(),
                currency: currency.to_string(),
                free: total - locked,
                lock: locked,
                detail: item.clone(),
            };
            assets.insert_raw(currency.to_string(), asset);
        }

        Ok(assets)
    }

    async fn sign(
        &self,
        ctx: &ExchangeContextPtr,
        mut param: exchange::RequestParam,
    ) -> anyhow::Result<exchange::RequestParam> {
        let (querystring, jwt) = RestAPI::make_jwt(&ctx.param.key, &param.body)?;
        // 헤더 설정
        param.headers.insert(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_str(&format!("Bearer {}", jwt))?,
        );

        if !querystring.is_empty()
            && (param.method == reqwest::Method::GET || param.method == reqwest::Method::DELETE)
        {
            param.path = format!("{}?{}", param.path, querystring);
            param.body = Default::default();
        }

        Ok(param)
    }

    async fn request(
        &self,
        context: &ExchangeContextPtr,
        param: exchange::RequestParam,
    ) -> anyhow::Result<(serde_json::Value, PacketTime)> {
        let (packet, ptime) = self.req_async(context, param).await?;
        let status = packet.status();
        let text = packet.text().await?;
        println!(
            "[bithumb] response({:?} : {}): {}",
            status,
            ptime.laytency().as_seconds_f64(),
            text
        );

        let json = if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
            json
        } else {
            return Err(anyhowln!(
                "[bithumb] failed to parse response({:?}) : {}",
                status,
                text
            ));
        };

        if !status.is_success() {
            return Err(anyhowln!("[bithumb] API error({:?}) : {}", status, text));
        }

        Ok((json, ptime))
    }

    async fn request_market(
        &self,
        context: &ExchangeContextPtr,
    ) -> anyhow::Result<DataSet<Market, MarketID>> {
        let ordered = {
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()?;
            let response = client.get("https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=20&page=1")
            .header("User-Agent", "Mozilla/5.0 (Rust reqwest)").send().await?;

            let body = response.json::<Vec<serde_json::Value>>().await?;
            // serde_json::from_str::<Vec<serde_json::Value>>(&body)?;
            let ordered = body
                .iter()
                .filter_map(|item| item["symbol"].as_str())
                .map(|s| s.to_string().to_uppercase())
                .collect::<HashSet<_>>();
            ordered
        };

        let symbols = {
            let (root, _packet) = self
                .request(
                    context,
                    exchange::RequestParam::new_mp(reqwest::Method::GET, "/v1/market/all"),
                )
                .await?;

            let symbols = root
                .as_array()
                .map(|v| {
                    v.iter()
                        .filter_map(|item| item["market"].as_str())
                        .filter(|s| {
                            s.split_once('-')
                                .filter(|(_, base)| ordered.contains(*base))
                                .is_some()
                        })
                        .map(|s| s.to_string())
                        .collect::<Vec<_>>()
                })
                .ok_or(anyhowln!("invalid market response format"))?;

            symbols
        };

        let bodies = future::join_all(symbols.iter().map(|item| {
            let readable = &(*self);
            async move {
                let ret = readable
                    .request(
                        context,
                        exchange::RequestParam::new_mpb(
                            reqwest::Method::GET,
                            "/v1/orders/chance",
                            json!({
                                "market": item,
                            }),
                        ),
                    )
                    .await;

                ret
            }
        }))
        .await;

        let mut markets = MarketSetBuilder::default();
        for result in bodies {
            let (root, packet) = result?;

            let market = &root["market"];
            let symbol = market["id"].as_str().ok_or(anyhowln!("invalid symbol"))?;
            let (quote, base) = match symbol.split_once('-') {
                Some((quote, base)) => (quote, base),
                None => return Err(anyhowln!("invalid symbol: {}", symbol)),
            };

            let state = if root["state"].as_str().filter(|s| *s == "active").is_none() {
                MarketState::Work
            } else {
                MarketState::Disable
            };

            let fee = FeeInfos {
                bm: CurrencyPair::new_quote(float::to_decimal_with_json(&root["maker_bid_fee"])?),
                bt: CurrencyPair::new_quote(float::to_decimal_with_json(&root["bid_fee"])?),
                sm: CurrencyPair::new_base(float::to_decimal_with_json(&root["maker_ask_fee"])?),
                st: CurrencyPair::new_base(float::to_decimal_with_json(&root["ask_fee"])?),
            };

            let least = float::to_decimal_with_json(&market["bid"]["min_total"])?;
            let market_id = MarketID::Spot(symbol.to_string());
            let ap_kind =
                self.specific_ap_precision
                    .get(symbol)
                    .cloned()
                    .unwrap_or(PrecisionKind::Tick(
                        float::to_decimal("0.00000001").unwrap(),
                    ));
            let pp_kind = self
                .specific_pp_precision
                .get(symbol)
                .cloned()
                .unwrap_or_else(|| {
                    if quote == "BTC" {
                        PrecisionKind::Tick(float::to_decimal("0.00000001").unwrap())
                    } else {
                        self.pp_kind_krw.clone()
                    }
                });

            let market = Market {
                ptime: packet.clone(),
                updated: Utc::now(),
                market_id: market_id.clone(),
                state: state,

                quote_currency: quote.to_uppercase(),
                base_currency: base.to_uppercase(),
                contract_size: Decimal::ONE,
                fee: fee,
                amount_limit: [
                    CurrencyPair::new_quote(least),
                    CurrencyPair::new_base(Decimal::MAX),
                ],
                price_limit: [Decimal::ZERO, Decimal::MAX],
                pp_kind: pp_kind,
                ap_kind: ap_kind,
                detail: root,
            };

            markets.insert(market.into());
        }

        Ok(markets.into())
    }
}

// v2 sends cumulative fills only on trade events; terminal events omit them.
#[derive(Default)]
struct OrderProceed {
    excute_fund: Decimal,
    excute_volume: Decimal,
    observed_volume: Decimal,
    fee: Decimal,
    trades: HashSet<String>,
}

const PRIVATE_WS_PATH: &str = "/v2/private";

pub struct WebsocketItf {
    proceeds: RwLock<HashMap<String, OrderProceed>>,
    completed: moka::future::Cache<String, ()>,
}

impl Default for WebsocketItf {
    fn default() -> Self {
        Self {
            proceeds: RwLock::new(HashMap::new()),
            completed: moka::future::Cache::builder()
                .max_capacity(2000)
                .time_to_live(std::time::Duration::from_secs(86400))
                .build(),
        }
    }
}

impl WebsocketItf {
    async fn reset_private_stream(&self) {
        // A new connection cannot account for fills missed on the previous one.
        // Leave reconciliation to Exchange::request_order_query.
        self.proceeds.write().await.clear();
    }

    async fn parse_private(
        &self,
        tp: &str,
        mut root: serde_json::Value,
    ) -> anyhow::Result<SubscribeResult> {
        let result = match tp {
            "myAsset" => {
                let ptime = root["tms"].as_i64().ok_or(anyhowln!("invalid timestamp"))?;
                let updated = root["asttms"]
                    .as_i64()
                    .ok_or(anyhowln!("invalid timestamp"))?;
                let time = Utc.timestamp_millis_opt(ptime).unwrap();
                let updated = Utc.timestamp_millis_opt(updated).unwrap();

                let mut assets = DataSet::<Asset>::new(PacketTime::new(&time), UpdateType::Partial);
                for item in root["ast"].as_array_mut().ok_or(anyhowln!("invalid ast"))? {
                    let currency = item["cu"]
                        .as_str()
                        .ok_or(anyhowln!("invalid currency"))?
                        .to_string();
                    let total = float::to_decimal_with_json(&item["b"])?;
                    let locked = float::to_decimal_with_json(&item["l"])?;

                    let asset = Asset {
                        ptime: time.into(),
                        updated: updated.clone(),
                        currency: currency.clone(),
                        free: total - locked,
                        lock: locked,
                        detail: item.take(),
                    };
                    assets.insert_raw(currency, asset);
                }

                SubscribeResult::Balance(assets)
            }
            "myOrder" => {
                let oid = root["oid"].as_str().ok_or(anyhowln!("invalid order_id"))?;
                if self.completed.contains_key(oid) {
                    return Ok(SubscribeResult::None);
                }
                let symbol = root["cd"].as_str().ok_or(anyhowln!("invalid code"))?;
                let market_id = MarketID::Spot(symbol.to_string());
                let timestamp = root["tms"].as_i64().ok_or(anyhowln!("invalid timestamp"))?;
                let time = Utc
                    .timestamp_millis_opt(timestamp)
                    .single()
                    .ok_or(anyhowln!("invalid timestamp"))?;
                let created = root["otms"]
                    .as_i64()
                    .ok_or(anyhowln!("invalid order_timestamp"))?;
                let created = Utc
                    .timestamp_millis_opt(created)
                    .single()
                    .ok_or(anyhowln!("invalid order_timestamp"))?;
                let side = match root["sd"].as_str() {
                    Some("buy") => OrderSide::Buy,
                    Some("sell") => OrderSide::Sell,
                    _ => return Err(anyhowln!("invalid side")),
                };
                // The shared Order model currently supports limit orders only.
                if root["ot"].as_str() != Some("limit") {
                    return Err(anyhowln!("unsupported bithumb order_type: {}", root["ot"]));
                }
                let price = float::to_decimal_with_json(&root["op"])?;
                let amount = float::to_decimal_with_json(&root["oq"])?;
                let event = root["s"].as_str().ok_or(anyhowln!("invalid state"))?;
                let state = match event {
                    "wait" => OrderState::Opened,
                    "trade" => OrderState::PartiallyFilled,
                    "done" if root["ct"].as_str().is_some() => OrderState::Cancelled,
                    "done" => OrderState::Filled,
                    "cancel" => OrderState::Cancelled,
                    _ => return Err(anyhowln!("unknown state")),
                };
                let mut cached_orders = self.proceeds.write().await;
                // Validate the entire trade before changing the cached totals.
                let trade = if event == "trade" {
                    Some((
                        root["tid"].as_str().ok_or(anyhowln!("invalid trade_id"))?,
                        float::to_decimal_with_json(&root["ea"])?,
                        float::to_decimal_with_json(&root["eq"])?,
                        float::to_decimal_with_json(&root["pf"])?,
                        float::to_decimal_with_json(&root["tq"])?,
                    ))
                } else {
                    None
                };
                let terminal = event == "done" || event == "cancel";
                if terminal && !cached_orders.contains_key(oid) {
                    // No stream history: do not overwrite the exchange cache with
                    // a fabricated terminal zero. Its normal REST sync will recover it.
                    return Ok(SubscribeResult::None);
                }
                let proceed = cached_orders.entry(oid.to_string()).or_default();
                if let Some((tid, fund, volume, fee, quantity)) = trade {
                    // ea/eq are cumulative; pf belongs to this individual trade.
                    if proceed.trades.contains(tid) {
                        return Ok(SubscribeResult::None);
                    }
                    proceed.trades.insert(tid.to_string());
                    if volume >= proceed.excute_volume {
                        proceed.excute_fund = fund;
                        proceed.excute_volume = volume;
                    }
                    proceed.observed_volume += quantity;
                    proceed.fee += fee;
                }
                if proceed.observed_volume != proceed.excute_volume
                    || (state == OrderState::Filled && proceed.excute_volume != amount)
                {
                    // Some fills were not observed on this connection. Preserve
                    // the synchronizable exchange cache instead of publishing partial fees.
                    if terminal {
                        cached_orders.remove(oid);
                    }
                    return Ok(SubscribeResult::None);
                }
                let avg = if proceed.excute_volume != Decimal::ZERO {
                    proceed.excute_fund / proceed.excute_volume
                } else {
                    Decimal::ZERO
                };
                let order = Order {
                    ptime: PacketTime::from_sendtime(&time),
                    updated: time,
                    oid: oid.to_string(),
                    cid: root["coid"].as_str().unwrap_or_default().to_string(),
                    kind: OrderKind::Limit,
                    price,
                    amount,
                    side,
                    is_postonly: root["tif"].as_str() == Some("post_only"),
                    is_reduce: false,
                    state,
                    avg,
                    proceed: CurrencyPair::new_base(proceed.excute_volume),
                    fee: CurrencyPair::new_quote(proceed.fee),
                    created,
                    detail: root.clone(),
                };
                if terminal {
                    cached_orders.remove(oid);
                    drop(cached_orders);
                    self.completed.insert(oid.to_string(), ()).await;
                }
                let mut os =
                    OrderSet::new(PacketTime::new(&time), MarketVal::Symbol(market_id.clone()));
                os.insert_raw(order);
                let mut ret = HashMap::<MarketID, OrderSet>::default();
                ret.insert(market_id, os);
                SubscribeResult::Order(ret)
            }
            _ => SubscribeResult::None,
        };

        Ok(result)
    }

    async fn parse_public(
        &self,
        tp: &str,
        mut root: serde_json::Value,
    ) -> anyhow::Result<SubscribeResult> {
        let result = match tp {
            "orderbook" => {
                let symbol = root["cd"].as_str().ok_or(anyhowln!("invalid code"))?;
                let tiemstamp = root["tms"].as_i64().ok_or(anyhowln!("invalid timestamp"))?;
                let time = Utc.timestamp_micros(tiemstamp).unwrap();
                let mut orderbook = OrderBook::new(
                    PacketTime::from_sendtime(&time),
                    MarketVal::Symbol(MarketID::Spot(symbol.to_string())),
                    time.clone(),
                );

                for item in root["obu"]
                    .as_array()
                    .ok_or(anyhowln!("invalid orderbook_units"))?
                {
                    let obj = item.as_object().ok_or(anyhowln!("invalid object"))?;
                    if let Some(sz) = obj
                        .get("as")
                        .map(|v| v.to_string())
                        .filter(|sz| *sz != "0.0")
                    {
                        orderbook.ask.push(Arc::new((
                            LazyDecimal::from(obj["ap"].to_string()),
                            LazyDecimal::from(sz),
                        )));
                    }

                    if let Some(sz) = obj
                        .get("bs")
                        .map(|v| v.to_string())
                        .filter(|sz| *sz != "0.0")
                    {
                        orderbook.bid.push(Arc::new((
                            LazyDecimal::from(obj["bp"].to_string()),
                            LazyDecimal::from(sz),
                        )));
                    }
                }
                orderbook.detail = root.take();
                SubscribeResult::Orderbook(orderbook)
            }
            "trade" => {
                let time = Utc::now();
                let mut ret = HashMap::<MarketID, PublicTradeSet>::default();

                let content = root["content"]
                    .as_object()
                    .or_else(|| root["data"].as_object())
                    .ok_or(anyhowln!("invalid trade response format"))?;

                // 빗썸 체결 정보 형식 확인 필요
                let symbol = content["symbol"]
                    .as_str()
                    .ok_or(anyhowln!("invalid symbol in trade"))?;
                let market_id = MarketID::Spot(symbol.to_string());

                let price = content["price"]
                    .as_str()
                    .ok_or(anyhowln!("invalid price in trade"))?;
                let volume = content["volume"]
                    .as_str()
                    .ok_or(anyhowln!("invalid volume in trade"))?;
                let side_str = content["side"].as_str().unwrap_or("buy");
                let datetime = content["datetime"]
                    .as_str()
                    .and_then(|s| {
                        // ISO 8601 또는 타임스탬프 형식 파싱
                        if let Ok(timestamp) = s.parse::<i64>() {
                            Utc.timestamp_millis_opt(timestamp).single()
                        } else {
                            chrono::DateTime::parse_from_rfc3339(s)
                                .ok()
                                .map(|dt| Utc.from_utc_datetime(&dt.naive_utc()))
                        }
                    })
                    .unwrap_or(Utc::now());

                let trade = PublicTrade {
                    ptime: PacketTime::new(&time),
                    updated: datetime,
                    quote: (price.into(), volume.into()),
                    side: if side_str == "bid" || side_str == "buy" {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    },
                    detail: json!(content),
                };

                if let Some(set) = ret.get_mut(&market_id) {
                    set.insert_raw(trade);
                } else {
                    let mut set = PublicTradeSet::new(
                        PacketTime::new(&time),
                        MarketVal::Symbol(market_id.clone()),
                        None,
                    );
                    set.insert_raw(trade);
                    ret.insert(market_id, set);
                }

                SubscribeResult::PublicTrades(ret)
            }
            "ticker" => {
                // ticker는 PublicTradeSet 대신 다른 형식일 수 있지만,
                // 현재 구조에서는 None 반환
                SubscribeResult::None
            }
            _ => SubscribeResult::None,
        };
        Ok(result)
    }

    pub fn specify_quantity(quantity: SubscribeQuantity) -> anyhow::Result<u64> {
        let num = match quantity {
            SubscribeQuantity::Much => 30,
            SubscribeQuantity::Least(str) | SubscribeQuantity::Fixed(str) => {
                let parsed = str.parse::<usize>()?;
                parsed
            }
            _ => 1,
        };

        Ok(num as u64)
    }
}

#[async_trait]
impl websocket::ExchangeSocketTrait for WebsocketItf {
    async fn subscribe(
        &self,
        _ctx: &ExchangeContextPtr,
        client: Websocket,
        request: &Option<(SubscribeType, serde_json::Value)>,
        subscribed: &HashMap<SubscribeType, Vec<serde_json::Value>>,
    ) -> anyhow::Result<()> {
        let s = if let Some((ty, value)) = request {
            let mut copied = subscribed
                .iter()
                .map(|(ty, v)| (ty.clone(), v.iter().collect::<Vec<_>>()))
                .collect::<HashMap<_, _>>();
            copied.entry(ty.clone()).or_insert(vec![]).push(value);
            copied
        } else {
            subscribed
                .iter()
                .map(|(ty, v)| (ty.clone(), v.iter().collect::<Vec<_>>()))
                .collect::<HashMap<_, _>>()
        };

        // 빗썸 웹소켓 요청 형식: [{"ticket": "UUID"}, {"type": "...", "codes": [...]}, {"format": "DEFAULT"}]
        let mut items = vec![json!({
            "ticket": uuid::Uuid::new_v4().to_string(),
        })];
        let body = s
            .iter()
            .map(|(ty, vs)| {
                let param = match ty {
                    SubscribeType::Balance => json!({
                        "type": "myAsset",
                    }),
                    SubscribeType::Position => {
                        // 빗썸은 현물 거래만 지원하므로 포지션 없음
                        return Err(anyhowln!("invalid position in bithumb"));
                    }
                    SubscribeType::Orderbook => {
                        let symbols = vs
                            .iter()
                            .filter_map(|v| v["symbol"].as_str())
                            .collect::<Vec<_>>();

                        json!({
                            "type": "orderbook",
                            "codes": symbols,
                        })
                    }
                    SubscribeType::Order => {
                        let items = vs
                            .iter()
                            .map(|v| v["symbol"].as_str())
                            .collect::<Option<Vec<_>>>()
                            .ok_or(anyhowln!("invalid symbol in order"))?;

                        json!({
                            "type": "myOrder",
                            "codes": items,
                        })
                    }
                    SubscribeType::PublicTrades => {
                        let symbols = vs
                            .iter()
                            .filter_map(|v| v["symbol"].as_str())
                            .collect::<Vec<_>>();

                        json!({
                            "type": "trade",
                            "codes": symbols,
                        })
                    }
                };
                Ok(param)
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        items.extend(body);
        items.push(json!({
            "format": "SIMPLE",
        }));

        let request = serde_json::Value::Array(items);
        client.send_text(request.to_string()).await?;

        Ok(())
    }

    async fn parse_msg(
        &self,
        _ctx: &ExchangeContextPtr,
        socket: Websocket,
        signal: &Signal,
    ) -> anyhow::Result<SubscribeResult> {
        let result = match signal {
            Signal::Opened => {
                if socket
                    .get_connected_url()
                    .is_some_and(|url| url.path().ends_with(PRIVATE_WS_PATH))
                {
                    self.reset_private_stream().await;
                }
                SubscribeResult::Authorized(true)
            }
            Signal::Closed => {
                if socket
                    .get_connected_url()
                    .is_some_and(|url| url.path().ends_with(PRIVATE_WS_PATH))
                {
                    self.reset_private_stream().await;
                }
                SubscribeResult::None
            }
            Signal::Received(data) => match data {
                Message::Binary(data) => {
                    let text = String::from_utf8_lossy(data.as_slice()).to_string();
                    let json: serde_json::Value = serde_json::from_str(text.as_str())?;
                    let ty = json["ty"]
                        .as_str()
                        .ok_or(anyhowln!("invalid type"))?
                        .to_string();
                    let result = match ty.as_str() {
                        "myAsset" | "myOrder" => self.parse_private(ty.as_str(), json).await,
                        "orderbook" => self.parse_public(ty.as_str(), json).await,
                        _ => Err(anyhowln!("unknown type: {}", ty)),
                    }?;
                    result
                }
                _ => SubscribeResult::None,
            },
            _ => SubscribeResult::None,
        };

        Ok(result)
    }

    async fn make_websocket_param(
        &self,
        ctx: &ExchangeContextPtr,
        group: &String,
        _request: &Option<(SubscribeType, serde_json::Value)>,
    ) -> anyhow::Result<ConnectParams> {
        let mut params = ctx.param.websocket.clone();
        if group == PRIVATE_WS_PATH {
            let (_, jwt) = RestAPI::make_jwt(&ctx.param.key, &Default::default())?;
            params.add_path(group.trim_start_matches("/").split("/").collect::<Vec<_>>())?;
            params.header.insert(
                reqwest::header::AUTHORIZATION.to_string(),
                format!("Bearer {}", jwt),
            );
        } else if let Some((path, _)) = group.split_once("?") {
            params.add_path(path.trim_start_matches("/").split("/").collect::<Vec<_>>())?;
        } else {
            params.add_path(group.trim_start_matches("/").split("/").collect::<Vec<_>>())?;
        }

        Ok(params)
    }

    async fn make_group_and_key(&self, param: &SubscribeParam) -> Option<(String, String)> {
        match param.ty {
            SubscribeType::Position => {
                // 빗썸은 현물 거래만 지원하므로 포지션 없음
                None
            }
            SubscribeType::Balance => Some((PRIVATE_WS_PATH.to_string(), "asset".to_string())),
            SubscribeType::Order => {
                let symbol = param.value["market"].as_str()?;
                let key = format!("{}{}", param.ty.clone() as u32, symbol);
                Some((PRIVATE_WS_PATH.to_string(), key))
            }

            SubscribeType::Orderbook | SubscribeType::PublicTrades => {
                let market = param.value["market"].as_str()?;
                let key = format!("{}{}", param.ty.clone() as u32, market);
                let symbol = param.value["symbol"].as_str()?;
                if let Some((quote, _base)) = symbol.split_once("-") {
                    let group = format!("/v1?{}", quote);
                    Some((group, key))
                } else {
                    Some(("/v1".to_string(), key)) // Public 웹소켓
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(state: &str) -> Value {
        json!({"ty":"myOrder", "cd":"KRW-BTC", "oid":"order-1", "coid":"client-1",
            "sd":"buy", "ot":"limit", "s":state, "op":"100", "oq":"5",
            "otms":1735689600000_i64, "tms":1735689600050_i64})
    }

    fn trade(id: &str, cumulative: &str, quantity: &str, funds: &str, fee: &str) -> Value {
        let mut value = event("trade");
        value["tid"] = json!(id);
        value["eq"] = json!(cumulative);
        value["tq"] = json!(quantity);
        value["ea"] = json!(funds);
        value["pf"] = json!(fee);
        value
    }

    fn order(result: SubscribeResult) -> OrderPtr {
        let SubscribeResult::Order(markets) = result else {
            panic!("expected order");
        };
        markets
            .values()
            .next()
            .unwrap()
            .get_datas()
            .values()
            .next()
            .unwrap()
            .clone()
    }

    fn assert_fee(order: &Order, fee: i64) {
        assert_eq!(
            serde_json::to_value(&order.fee).unwrap(),
            serde_json::to_value(CurrencyPair::new_quote(Decimal::from(fee))).unwrap()
        );
    }

    #[tokio::test]
    async fn ordered_stream_completes_using_only_received_fills() {
        let ws = WebsocketItf::default();
        ws.parse_private("myOrder", event("wait")).await.unwrap();
        ws.parse_private("myOrder", trade("T1", "2", "2", "200", "1"))
            .await
            .unwrap();
        let partial = order(
            ws.parse_private("myOrder", trade("T2", "5", "3", "550", "2"))
                .await
                .unwrap(),
        );
        assert_eq!(partial.proceed_real(), Decimal::from(5));
        assert_fee(&partial, 3);
        let done = order(ws.parse_private("myOrder", event("done")).await.unwrap());
        assert_eq!(done.state, OrderState::Filled);
        assert_eq!(done.proceed_real(), Decimal::from(5));
        assert_eq!(done.avg, Decimal::from(110));
        assert_fee(&done, 3);
        assert!(ws.proceeds.read().await.is_empty());
    }

    #[tokio::test]
    async fn immediate_trade_without_wait_is_supported() {
        let ws = WebsocketItf::default();
        ws.parse_private("myOrder", trade("T1", "5", "5", "500", "1"))
            .await
            .unwrap();
        assert_eq!(
            order(ws.parse_private("myOrder", event("done")).await.unwrap()).state,
            OrderState::Filled
        );
    }

    #[tokio::test]
    async fn duplicate_terminal_and_late_trade_do_not_overwrite_completed_order() {
        let ws = WebsocketItf::default();
        ws.parse_private("myOrder", trade("T1", "5", "5", "500", "1"))
            .await
            .unwrap();
        ws.parse_private("myOrder", event("done")).await.unwrap();
        for message in [event("done"), trade("T1", "5", "5", "500", "1")] {
            assert!(matches!(
                ws.parse_private("myOrder", message).await.unwrap(),
                SubscribeResult::None
            ));
        }
    }

    #[tokio::test]
    async fn reconnect_leaves_missing_fills_for_existing_exchange_rest_sync() {
        let ws = WebsocketItf::default();
        ws.parse_private("myOrder", event("wait")).await.unwrap();
        ws.parse_private("myOrder", trade("T1", "2", "2", "200", "1"))
            .await
            .unwrap();
        ws.reset_private_stream().await;
        assert!(matches!(
            ws.parse_private("myOrder", event("done")).await.unwrap(),
            SubscribeResult::None
        ));
        assert!(!ws.completed.contains_key("order-1"));
        // Only the final fill was seen after reconnect: its cumulative quantity
        // does not mean that we observed all fees. Do not publish incomplete totals.
        assert!(matches!(
            ws.parse_private("myOrder", trade("T2", "5", "3", "550", "2"))
                .await
                .unwrap(),
            SubscribeResult::None
        ));
        assert!(matches!(
            ws.parse_private("myOrder", event("done")).await.unwrap(),
            SubscribeResult::None
        ));
    }

    #[tokio::test]
    async fn partial_fill_then_cancel_keeps_stream_totals() {
        let ws = WebsocketItf::default();
        ws.parse_private("myOrder", trade("T1", "2", "2", "220", "1"))
            .await
            .unwrap();
        let mut done = event("done");
        done["ct"] = json!("tif_cancel");
        let result = order(ws.parse_private("myOrder", done).await.unwrap());
        assert_eq!(result.state, OrderState::Cancelled);
        assert_eq!(result.proceed_real(), Decimal::from(2));
        assert_eq!(result.avg, Decimal::from(110));
        assert_fee(&result, 1);
    }

    #[tokio::test]
    async fn unfilled_cancel_and_duplicate_trade_are_handled_without_rest() {
        let ws = WebsocketItf::default();
        ws.parse_private("myOrder", event("wait")).await.unwrap();
        let cancelled = order(ws.parse_private("myOrder", event("cancel")).await.unwrap());
        assert_eq!(cancelled.proceed_real(), Decimal::ZERO);
        assert_eq!(cancelled.state, OrderState::Cancelled);
        let ws = WebsocketItf::default();
        let t = trade("T1", "2", "2", "200", "1");
        ws.parse_private("myOrder", t.clone()).await.unwrap();
        assert!(matches!(
            ws.parse_private("myOrder", t).await.unwrap(),
            SubscribeResult::None
        ));
    }

    #[tokio::test]
    async fn missing_trade_fields_fail_without_changing_totals() {
        let ws = WebsocketItf::default();
        let mut invalid = trade("T1", "2", "2", "200", "1");
        invalid["pf"] = Value::Null;
        assert!(ws.parse_private("myOrder", invalid).await.is_err());
        assert!(ws.proceeds.read().await.is_empty());
    }

    #[test]
    fn query_auth_uses_sha512_and_websocket_auth_omits_query_hash() {
        let key: Arc<ExchangeKey> = Arc::new(
            serde_json::from_value(json!({
                "tag": "test", "exchange": "bithumb", "is_testnet": false,
                "email": "", "key": "test-key", "secret": "test-secret",
                "passphrase": ""
            }))
            .unwrap(),
        );
        let payload = |token: &str| -> Value {
            let bytes = base64::Engine::decode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD,
                token.split('.').nth(1).unwrap(),
            )
            .unwrap();
            serde_json::from_slice(&bytes).unwrap()
        };
        let (query, token) = RestAPI::make_jwt(&key, &json!({"uuid": "order-1"})).unwrap();
        assert_eq!(query, "uuid=order-1");
        let claims = payload(&token);
        assert_eq!(claims["query_hash_alg"], "SHA512");
        assert_eq!(claims["query_hash"], "cfaf0ba2024e09fe7410168b5a1f11a08f8fe7799496f40fe60892aaf70b003850213d5d7eb4abb8b01c8497e4f6e7402f6ac10aa52455b04c64236e9ff5de9c");
        let (_, token) = RestAPI::make_jwt(&key, &Value::Null).unwrap();
        assert!(payload(&token).get("query_hash").is_none());
    }

    #[tokio::test]
    async fn private_groups_use_v2_and_public_groups_keep_v1() {
        let ws = WebsocketItf::default();
        for ty in [
            SubscribeType::Order,
            SubscribeType::Balance,
            SubscribeType::Orderbook,
        ] {
            let expected = if ty == SubscribeType::Orderbook {
                "/v1?KRW"
            } else {
                "/v2/private"
            };
            let param = SubscribeParam {
                ty,
                value: json!({"market":"KRW-BTC", "symbol":"KRW-BTC"}),
            };
            assert_eq!(
                websocket::ExchangeSocketTrait::make_group_and_key(&ws, &param)
                    .await
                    .unwrap()
                    .0,
                expected
            );
        }
    }

    #[tokio::test]
    async fn v2_asset_response_is_unchanged() {
        let result = WebsocketItf::default()
            .parse_private(
                "myAsset",
                json!({
                    "ty":"myAsset", "tms":1735689600050_i64, "asttms":1735689600000_i64,
                    "ast":[{"cu":"KRW", "b":"100", "l":"20"}]
                }),
            )
            .await
            .unwrap();
        let SubscribeResult::Balance(assets) = result else {
            panic!("expected balance");
        };
        assert_eq!(assets.get_datas()["KRW"].free, Decimal::from(80));
        assert_eq!(assets.get_datas()["KRW"].lock, Decimal::from(20));
    }
}
