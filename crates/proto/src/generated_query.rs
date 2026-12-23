#![allow(non_camel_case_types)]
#![allow(dead_code)]
#![allow(unreachable_code)]

#[allow(unused_imports)]
use binschema_runtime::{BitStreamEncoder, BitStreamDecoder, Endianness, BitOrder, Result, BinSchemaError, EncodeContext, FieldValue};
#[allow(unused_imports)]
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq)]
pub enum QueryFrameMsg {
    QueryRequest(QueryRequestOutput),
    LabelNamesRequest(LabelNamesRequestOutput),
    LabelValuesRequest(LabelValuesRequestOutput),
    FleetStatusRequest(FleetStatusRequestOutput),
    IssueListRequest(IssueListRequestOutput),
    IssueOccurrencesRequest(IssueOccurrencesRequestOutput),
    DashboardListRequest(DashboardListRequestOutput),
    DashboardGetRequest(DashboardGetRequestOutput),
    DashboardPutRequest(DashboardPutRequestOutput),
    DashboardDeleteRequest(DashboardDeleteRequestOutput),
    SchemaMsg(SchemaMsgOutput),
    BatchMsg(BatchMsgOutput),
    ResponseSuperseded(ResponseSupersededOutput),
    QueryStats(QueryStatsOutput),
    EndOfStream(EndOfStreamOutput),
    LabelNamesResponse(LabelNamesResponseOutput),
    LabelValuesResponse(LabelValuesResponseOutput),
    FleetStatusResponse(FleetStatusResponseOutput),
    IssueListResponse(IssueListResponseOutput),
    IssueOccurrencesResponse(IssueOccurrencesResponseOutput),
    DashboardListResponse(DashboardListResponseOutput),
    DashboardGetResponse(DashboardGetResponseOutput),
    DashboardPutResponse(DashboardPutResponseOutput),
    DashboardDeleteResponse(DashboardDeleteResponseOutput),
    StreamError(StreamErrorOutput),
}

impl QueryFrameMsg {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        match self {
            QueryFrameMsg::QueryRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::LabelNamesRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::LabelValuesRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::FleetStatusRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::IssueListRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::IssueOccurrencesRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardListRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardGetRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardPutRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardDeleteRequest(v) => v.encode_into(encoder)?,
            QueryFrameMsg::SchemaMsg(v) => v.encode_into(encoder)?,
            QueryFrameMsg::BatchMsg(v) => v.encode_into(encoder)?,
            QueryFrameMsg::ResponseSuperseded(v) => v.encode_into(encoder)?,
            QueryFrameMsg::QueryStats(v) => v.encode_into(encoder)?,
            QueryFrameMsg::EndOfStream(v) => v.encode_into(encoder)?,
            QueryFrameMsg::LabelNamesResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::LabelValuesResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::FleetStatusResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::IssueListResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::IssueOccurrencesResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardListResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardGetResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardPutResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::DashboardDeleteResponse(v) => v.encode_into(encoder)?,
            QueryFrameMsg::StreamError(v) => v.encode_into(encoder)?,
        }
        Ok(())
    }

    /// The schema's name for the type of this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            QueryFrameMsg::QueryRequest(_) => "QueryRequest",
            QueryFrameMsg::LabelNamesRequest(_) => "LabelNamesRequest",
            QueryFrameMsg::LabelValuesRequest(_) => "LabelValuesRequest",
            QueryFrameMsg::FleetStatusRequest(_) => "FleetStatusRequest",
            QueryFrameMsg::IssueListRequest(_) => "IssueListRequest",
            QueryFrameMsg::IssueOccurrencesRequest(_) => "IssueOccurrencesRequest",
            QueryFrameMsg::DashboardListRequest(_) => "DashboardListRequest",
            QueryFrameMsg::DashboardGetRequest(_) => "DashboardGetRequest",
            QueryFrameMsg::DashboardPutRequest(_) => "DashboardPutRequest",
            QueryFrameMsg::DashboardDeleteRequest(_) => "DashboardDeleteRequest",
            QueryFrameMsg::SchemaMsg(_) => "SchemaMsg",
            QueryFrameMsg::BatchMsg(_) => "BatchMsg",
            QueryFrameMsg::ResponseSuperseded(_) => "ResponseSuperseded",
            QueryFrameMsg::QueryStats(_) => "QueryStats",
            QueryFrameMsg::EndOfStream(_) => "EndOfStream",
            QueryFrameMsg::LabelNamesResponse(_) => "LabelNamesResponse",
            QueryFrameMsg::LabelValuesResponse(_) => "LabelValuesResponse",
            QueryFrameMsg::FleetStatusResponse(_) => "FleetStatusResponse",
            QueryFrameMsg::IssueListResponse(_) => "IssueListResponse",
            QueryFrameMsg::IssueOccurrencesResponse(_) => "IssueOccurrencesResponse",
            QueryFrameMsg::DashboardListResponse(_) => "DashboardListResponse",
            QueryFrameMsg::DashboardGetResponse(_) => "DashboardGetResponse",
            QueryFrameMsg::DashboardPutResponse(_) => "DashboardPutResponse",
            QueryFrameMsg::DashboardDeleteResponse(_) => "DashboardDeleteResponse",
            QueryFrameMsg::StreamError(_) => "StreamError",
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value = decoder.peek_uint8()?;
        if value == 1 {
            return Ok(QueryFrameMsg::QueryRequest(QueryRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 2 {
            return Ok(QueryFrameMsg::LabelNamesRequest(LabelNamesRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 3 {
            return Ok(QueryFrameMsg::LabelValuesRequest(LabelValuesRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 4 {
            return Ok(QueryFrameMsg::FleetStatusRequest(FleetStatusRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 5 {
            return Ok(QueryFrameMsg::IssueListRequest(IssueListRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 6 {
            return Ok(QueryFrameMsg::IssueOccurrencesRequest(IssueOccurrencesRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 7 {
            return Ok(QueryFrameMsg::DashboardListRequest(DashboardListRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 8 {
            return Ok(QueryFrameMsg::DashboardGetRequest(DashboardGetRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 9 {
            return Ok(QueryFrameMsg::DashboardPutRequest(DashboardPutRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 10 {
            return Ok(QueryFrameMsg::DashboardDeleteRequest(DashboardDeleteRequestOutput::decode_with_decoder(decoder)?));
        }
        if value == 16 {
            return Ok(QueryFrameMsg::SchemaMsg(SchemaMsgOutput::decode_with_decoder(decoder)?));
        }
        if value == 17 {
            return Ok(QueryFrameMsg::BatchMsg(BatchMsgOutput::decode_with_decoder(decoder)?));
        }
        if value == 18 {
            return Ok(QueryFrameMsg::ResponseSuperseded(ResponseSupersededOutput::decode_with_decoder(decoder)?));
        }
        if value == 30 {
            return Ok(QueryFrameMsg::QueryStats(QueryStatsOutput::decode_with_decoder(decoder)?));
        }
        if value == 31 {
            return Ok(QueryFrameMsg::EndOfStream(EndOfStreamOutput::decode_with_decoder(decoder)?));
        }
        if value == 32 {
            return Ok(QueryFrameMsg::LabelNamesResponse(LabelNamesResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 33 {
            return Ok(QueryFrameMsg::LabelValuesResponse(LabelValuesResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 34 {
            return Ok(QueryFrameMsg::FleetStatusResponse(FleetStatusResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 35 {
            return Ok(QueryFrameMsg::IssueListResponse(IssueListResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 36 {
            return Ok(QueryFrameMsg::IssueOccurrencesResponse(IssueOccurrencesResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 37 {
            return Ok(QueryFrameMsg::DashboardListResponse(DashboardListResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 38 {
            return Ok(QueryFrameMsg::DashboardGetResponse(DashboardGetResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 39 {
            return Ok(QueryFrameMsg::DashboardPutResponse(DashboardPutResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 40 {
            return Ok(QueryFrameMsg::DashboardDeleteResponse(DashboardDeleteResponseOutput::decode_with_decoder(decoder)?));
        }
        if value == 240 {
            return Ok(QueryFrameMsg::StreamError(StreamErrorOutput::decode_with_decoder(decoder)?));
        }
        Err(binschema_runtime::BinSchemaError::InvalidVariant(format!("unknown discriminator value: {}", value)))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryFrame {
    pub msg: QueryFrameMsg,
}

impl QueryFrame {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        self.msg.encode_into(encoder)?;
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let msg_ = QueryFrameMsg::decode_with_decoder(decoder)?;
        Ok(Self {
            msg: msg_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryRequestInput {
    pub signal: u8,
    pub matchers: Vec<Matcher>,
    pub ts_min_present: u8,
    pub ts_min: u64,
    pub ts_max_present: u8,
    pub ts_max: u64,
    pub sql: std::string::String,
    pub limit: u64,
    pub request_id: std::string::String,
    pub trace_id: Vec<u8>,
    pub body_contains: std::string::String,
    pub live: u8,
    pub with_labels: u8,
    pub capabilities: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryRequestOutput {
    pub tag: u8,
    pub signal: u8,
    pub matchers: Vec<Matcher>,
    pub ts_min_present: u8,
    pub ts_min: u64,
    pub ts_max_present: u8,
    pub ts_max: u64,
    pub sql: std::string::String,
    pub limit: u64,
    pub request_id: std::string::String,
    pub trace_id: Vec<u8>,
    pub body_contains: std::string::String,
    pub live: u8,
    pub with_labels: u8,
    pub capabilities: u32,
}

pub type QueryRequest = QueryRequestOutput;

impl QueryRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(1);
        encoder.write_byte(self.signal);
        encoder.write_length(self.matchers.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.matchers.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_byte(self.ts_min_present);
        encoder.write_u64_be(self.ts_min);
        encoder.write_byte(self.ts_max_present);
        encoder.write_u64_be(self.ts_max);
        encoder.write_length(self.sql.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.sql.as_bytes());
        encoder.write_u64_be(self.limit);
        encoder.write_length(self.request_id.chars().count() as u64, 2, Endianness::BigEndian)?;
        for unit in self.request_id.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_length(self.trace_id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(&self.trace_id);
        encoder.write_length(self.body_contains.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body_contains.as_bytes());
        encoder.write_byte(self.live);
        encoder.write_byte(self.with_labels);
        encoder.write_u32_be(self.capabilities);
        Ok(())
    }

}

impl QueryRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 1u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 1, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let mut matchers_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 4));
        for _ in 0..length {
            let item = Matcher::decode_with_decoder(decoder)?;
            matchers_.push(item);
        }
        let ts_min_present_ = decoder.read_byte()?;
        let ts_min_ = decoder.read_u64_be()?;
        let ts_max_present_ = decoder.read_byte()?;
        let ts_max_ = decoder.read_u64_be()?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let sql_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let limit_ = decoder.read_u64_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let request_id_: std::string::String = bytes.iter().map(|&b| b as char).collect();
        let length = decoder.read_u16_be()? as usize;
        let trace_id_ = decoder.read_bytes_vec(length)?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let body_contains_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let live_ = decoder.read_byte()?;
        let with_labels_ = decoder.read_byte()?;
        let capabilities_ = decoder.read_u32_be()?;
        Ok(Self {
            tag: tag_,
            signal: signal_,
            matchers: matchers_,
            ts_min_present: ts_min_present_,
            ts_min: ts_min_,
            ts_max_present: ts_max_present_,
            ts_max: ts_max_,
            sql: sql_,
            limit: limit_,
            request_id: request_id_,
            trace_id: trace_id_,
            body_contains: body_contains_,
            live: live_,
            with_labels: with_labels_,
            capabilities: capabilities_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(1);
        encoder.write_byte(self.signal);
        encoder.write_length(self.matchers.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.matchers.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_byte(self.ts_min_present);
        encoder.write_u64_be(self.ts_min);
        encoder.write_byte(self.ts_max_present);
        encoder.write_u64_be(self.ts_max);
        encoder.write_length(self.sql.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.sql.as_bytes());
        encoder.write_u64_be(self.limit);
        encoder.write_length(self.request_id.chars().count() as u64, 2, Endianness::BigEndian)?;
        for unit in self.request_id.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_length(self.trace_id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(&self.trace_id);
        encoder.write_length(self.body_contains.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body_contains.as_bytes());
        encoder.write_byte(self.live);
        encoder.write_byte(self.with_labels);
        encoder.write_u32_be(self.capabilities);
        Ok(())
    }

}

impl From<QueryRequestOutput> for QueryRequestInput {
    fn from(o: QueryRequestOutput) -> Self {
        Self {
            signal: o.signal,
            matchers: o.matchers,
            ts_min_present: o.ts_min_present,
            ts_min: o.ts_min,
            ts_max_present: o.ts_max_present,
            ts_max: o.ts_max,
            sql: o.sql,
            limit: o.limit,
            request_id: o.request_id,
            trace_id: o.trace_id,
            body_contains: o.body_contains,
            live: o.live,
            with_labels: o.with_labels,
            capabilities: o.capabilities,
        }
    }
}

impl From<QueryRequestInput> for QueryRequestOutput {
    fn from(i: QueryRequestInput) -> Self {
        Self {
            tag: 1u8,
            signal: i.signal,
            matchers: i.matchers,
            ts_min_present: i.ts_min_present,
            ts_min: i.ts_min,
            ts_max_present: i.ts_max_present,
            ts_max: i.ts_max,
            sql: i.sql,
            limit: i.limit,
            request_id: i.request_id,
            trace_id: i.trace_id,
            body_contains: i.body_contains,
            live: i.live,
            with_labels: i.with_labels,
            capabilities: i.capabilities,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Matcher {
    pub name: std::string::String,
    pub value: std::string::String,
}

impl Matcher {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.name.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.name.as_bytes());
        encoder.write_length(self.value.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.value.as_bytes());
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let name_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let value_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            name: name_,
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelNamesRequestInput {
    pub signal: u8,
    pub ts_min_present: u8,
    pub ts_min: u64,
    pub ts_max_present: u8,
    pub ts_max: u64,
    pub capabilities: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelNamesRequestOutput {
    pub tag: u8,
    pub signal: u8,
    pub ts_min_present: u8,
    pub ts_min: u64,
    pub ts_max_present: u8,
    pub ts_max: u64,
    pub capabilities: u32,
}

pub type LabelNamesRequest = LabelNamesRequestOutput;

impl LabelNamesRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(2);
        encoder.write_byte(self.signal);
        encoder.write_byte(self.ts_min_present);
        encoder.write_u64_be(self.ts_min);
        encoder.write_byte(self.ts_max_present);
        encoder.write_u64_be(self.ts_max);
        encoder.write_u32_be(self.capabilities);
        Ok(())
    }

}

impl LabelNamesRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 2u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 2, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let ts_min_present_ = decoder.read_byte()?;
        let ts_min_ = decoder.read_u64_be()?;
        let ts_max_present_ = decoder.read_byte()?;
        let ts_max_ = decoder.read_u64_be()?;
        let capabilities_ = decoder.read_u32_be()?;
        Ok(Self {
            tag: tag_,
            signal: signal_,
            ts_min_present: ts_min_present_,
            ts_min: ts_min_,
            ts_max_present: ts_max_present_,
            ts_max: ts_max_,
            capabilities: capabilities_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(2);
        encoder.write_byte(self.signal);
        encoder.write_byte(self.ts_min_present);
        encoder.write_u64_be(self.ts_min);
        encoder.write_byte(self.ts_max_present);
        encoder.write_u64_be(self.ts_max);
        encoder.write_u32_be(self.capabilities);
        Ok(())
    }

}

impl From<LabelNamesRequestOutput> for LabelNamesRequestInput {
    fn from(o: LabelNamesRequestOutput) -> Self {
        Self {
            signal: o.signal,
            ts_min_present: o.ts_min_present,
            ts_min: o.ts_min,
            ts_max_present: o.ts_max_present,
            ts_max: o.ts_max,
            capabilities: o.capabilities,
        }
    }
}

impl From<LabelNamesRequestInput> for LabelNamesRequestOutput {
    fn from(i: LabelNamesRequestInput) -> Self {
        Self {
            tag: 2u8,
            signal: i.signal,
            ts_min_present: i.ts_min_present,
            ts_min: i.ts_min,
            ts_max_present: i.ts_max_present,
            ts_max: i.ts_max,
            capabilities: i.capabilities,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelValuesRequestInput {
    pub signal: u8,
    pub label_name: std::string::String,
    pub ts_min_present: u8,
    pub ts_min: u64,
    pub ts_max_present: u8,
    pub ts_max: u64,
    pub capabilities: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelValuesRequestOutput {
    pub tag: u8,
    pub signal: u8,
    pub label_name: std::string::String,
    pub ts_min_present: u8,
    pub ts_min: u64,
    pub ts_max_present: u8,
    pub ts_max: u64,
    pub capabilities: u32,
}

pub type LabelValuesRequest = LabelValuesRequestOutput;

impl LabelValuesRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(3);
        encoder.write_byte(self.signal);
        encoder.write_length(self.label_name.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.label_name.as_bytes());
        encoder.write_byte(self.ts_min_present);
        encoder.write_u64_be(self.ts_min);
        encoder.write_byte(self.ts_max_present);
        encoder.write_u64_be(self.ts_max);
        encoder.write_u32_be(self.capabilities);
        Ok(())
    }

}

impl LabelValuesRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 3u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 3, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let label_name_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let ts_min_present_ = decoder.read_byte()?;
        let ts_min_ = decoder.read_u64_be()?;
        let ts_max_present_ = decoder.read_byte()?;
        let ts_max_ = decoder.read_u64_be()?;
        let capabilities_ = decoder.read_u32_be()?;
        Ok(Self {
            tag: tag_,
            signal: signal_,
            label_name: label_name_,
            ts_min_present: ts_min_present_,
            ts_min: ts_min_,
            ts_max_present: ts_max_present_,
            ts_max: ts_max_,
            capabilities: capabilities_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(3);
        encoder.write_byte(self.signal);
        encoder.write_length(self.label_name.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.label_name.as_bytes());
        encoder.write_byte(self.ts_min_present);
        encoder.write_u64_be(self.ts_min);
        encoder.write_byte(self.ts_max_present);
        encoder.write_u64_be(self.ts_max);
        encoder.write_u32_be(self.capabilities);
        Ok(())
    }

}

impl From<LabelValuesRequestOutput> for LabelValuesRequestInput {
    fn from(o: LabelValuesRequestOutput) -> Self {
        Self {
            signal: o.signal,
            label_name: o.label_name,
            ts_min_present: o.ts_min_present,
            ts_min: o.ts_min,
            ts_max_present: o.ts_max_present,
            ts_max: o.ts_max,
            capabilities: o.capabilities,
        }
    }
}

impl From<LabelValuesRequestInput> for LabelValuesRequestOutput {
    fn from(i: LabelValuesRequestInput) -> Self {
        Self {
            tag: 3u8,
            signal: i.signal,
            label_name: i.label_name,
            ts_min_present: i.ts_min_present,
            ts_min: i.ts_min,
            ts_max_present: i.ts_max_present,
            ts_max: i.ts_max,
            capabilities: i.capabilities,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelNamesResponseInput {
    pub names: Vec<std::string::String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelNamesResponseOutput {
    pub tag: u8,
    pub names: Vec<std::string::String>,
}

pub type LabelNamesResponse = LabelNamesResponseOutput;

impl LabelNamesResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(32);
        encoder.write_length(self.names.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.names.iter() {
            encoder.write_length(item.len() as u64, 2, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl LabelNamesResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 32u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 32, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let mut names_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 2));
        for _ in 0..length {
            let item = {
                let length = decoder.read_u16_be()? as usize;
                let bytes = decoder.read_bytes_vec(length)?;
                let text = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
                text
            };
            names_.push(item);
        }
        Ok(Self {
            tag: tag_,
            names: names_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(32);
        encoder.write_length(self.names.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.names.iter() {
            encoder.write_length(item.len() as u64, 2, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl From<LabelNamesResponseOutput> for LabelNamesResponseInput {
    fn from(o: LabelNamesResponseOutput) -> Self {
        Self {
            names: o.names,
        }
    }
}

impl From<LabelNamesResponseInput> for LabelNamesResponseOutput {
    fn from(i: LabelNamesResponseInput) -> Self {
        Self {
            tag: 32u8,
            names: i.names,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelValuesResponseInput {
    pub values: Vec<std::string::String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelValuesResponseOutput {
    pub tag: u8,
    pub values: Vec<std::string::String>,
}

pub type LabelValuesResponse = LabelValuesResponseOutput;

impl LabelValuesResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(33);
        encoder.write_length(self.values.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.values.iter() {
            encoder.write_length(item.len() as u64, 2, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl LabelValuesResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 33u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 33, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let mut values_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 2));
        for _ in 0..length {
            let item = {
                let length = decoder.read_u16_be()? as usize;
                let bytes = decoder.read_bytes_vec(length)?;
                let text = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
                text
            };
            values_.push(item);
        }
        Ok(Self {
            tag: tag_,
            values: values_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(33);
        encoder.write_length(self.values.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.values.iter() {
            encoder.write_length(item.len() as u64, 2, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl From<LabelValuesResponseOutput> for LabelValuesResponseInput {
    fn from(o: LabelValuesResponseOutput) -> Self {
        Self {
            values: o.values,
        }
    }
}

impl From<LabelValuesResponseInput> for LabelValuesResponseOutput {
    fn from(i: LabelValuesResponseInput) -> Self {
        Self {
            tag: 33u8,
            values: i.values,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FleetStatusRequestInput {
}

#[derive(Debug, Clone, PartialEq)]
pub struct FleetStatusRequestOutput {
    pub tag: u8,
}

pub type FleetStatusRequest = FleetStatusRequestOutput;

impl FleetStatusRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(4);
        Ok(())
    }

}

impl FleetStatusRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 4u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 4, got ", tag_)));
        }
        Ok(Self {
            tag: tag_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(4);
        Ok(())
    }

}

impl From<FleetStatusRequestOutput> for FleetStatusRequestInput {
    fn from(_o: FleetStatusRequestOutput) -> Self {
        Self {
        }
    }
}

impl From<FleetStatusRequestInput> for FleetStatusRequestOutput {
    fn from(_i: FleetStatusRequestInput) -> Self {
        Self {
            tag: 4u8,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FleetStatusResponseInput {
    pub instances_json: Vec<std::string::String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FleetStatusResponseOutput {
    pub tag: u8,
    pub instances_json: Vec<std::string::String>,
}

pub type FleetStatusResponse = FleetStatusResponseOutput;

impl FleetStatusResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(34);
        encoder.write_length(self.instances_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.instances_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl FleetStatusResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 34u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 34, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let mut instances_json_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 4));
        for _ in 0..length {
            let item = {
                let length = decoder.read_u32_be()? as usize;
                let bytes = decoder.read_bytes_vec(length)?;
                let text = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
                text
            };
            instances_json_.push(item);
        }
        Ok(Self {
            tag: tag_,
            instances_json: instances_json_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(34);
        encoder.write_length(self.instances_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.instances_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl From<FleetStatusResponseOutput> for FleetStatusResponseInput {
    fn from(o: FleetStatusResponseOutput) -> Self {
        Self {
            instances_json: o.instances_json,
        }
    }
}

impl From<FleetStatusResponseInput> for FleetStatusResponseOutput {
    fn from(i: FleetStatusResponseInput) -> Self {
        Self {
            tag: 34u8,
            instances_json: i.instances_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueListRequestInput {
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueListRequestOutput {
    pub tag: u8,
    pub limit: u32,
}

pub type IssueListRequest = IssueListRequestOutput;

impl IssueListRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(5);
        encoder.write_u32_be(self.limit);
        Ok(())
    }

}

impl IssueListRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 5u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 5, got ", tag_)));
        }
        let limit_ = decoder.read_u32_be()?;
        Ok(Self {
            tag: tag_,
            limit: limit_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(5);
        encoder.write_u32_be(self.limit);
        Ok(())
    }

}

impl From<IssueListRequestOutput> for IssueListRequestInput {
    fn from(o: IssueListRequestOutput) -> Self {
        Self {
            limit: o.limit,
        }
    }
}

impl From<IssueListRequestInput> for IssueListRequestOutput {
    fn from(i: IssueListRequestInput) -> Self {
        Self {
            tag: 5u8,
            limit: i.limit,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueListResponseInput {
    pub issues_json: Vec<std::string::String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueListResponseOutput {
    pub tag: u8,
    pub issues_json: Vec<std::string::String>,
}

pub type IssueListResponse = IssueListResponseOutput;

impl IssueListResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(35);
        encoder.write_length(self.issues_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.issues_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl IssueListResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 35u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 35, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let mut issues_json_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 4));
        for _ in 0..length {
            let item = {
                let length = decoder.read_u32_be()? as usize;
                let bytes = decoder.read_bytes_vec(length)?;
                let text = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
                text
            };
            issues_json_.push(item);
        }
        Ok(Self {
            tag: tag_,
            issues_json: issues_json_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(35);
        encoder.write_length(self.issues_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.issues_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl From<IssueListResponseOutput> for IssueListResponseInput {
    fn from(o: IssueListResponseOutput) -> Self {
        Self {
            issues_json: o.issues_json,
        }
    }
}

impl From<IssueListResponseInput> for IssueListResponseOutput {
    fn from(i: IssueListResponseInput) -> Self {
        Self {
            tag: 35u8,
            issues_json: i.issues_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueOccurrencesRequestInput {
    pub issue_id: Vec<u8>,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueOccurrencesRequestOutput {
    pub tag: u8,
    pub issue_id: Vec<u8>,
    pub limit: u32,
}

pub type IssueOccurrencesRequest = IssueOccurrencesRequestOutput;

impl IssueOccurrencesRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(6);
        encoder.write_length(self.issue_id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(&self.issue_id);
        encoder.write_u32_be(self.limit);
        Ok(())
    }

}

impl IssueOccurrencesRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 6u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 6, got ", tag_)));
        }
        let length = decoder.read_u16_be()? as usize;
        let issue_id_ = decoder.read_bytes_vec(length)?;
        let limit_ = decoder.read_u32_be()?;
        Ok(Self {
            tag: tag_,
            issue_id: issue_id_,
            limit: limit_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(6);
        encoder.write_length(self.issue_id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(&self.issue_id);
        encoder.write_u32_be(self.limit);
        Ok(())
    }

}

impl From<IssueOccurrencesRequestOutput> for IssueOccurrencesRequestInput {
    fn from(o: IssueOccurrencesRequestOutput) -> Self {
        Self {
            issue_id: o.issue_id,
            limit: o.limit,
        }
    }
}

impl From<IssueOccurrencesRequestInput> for IssueOccurrencesRequestOutput {
    fn from(i: IssueOccurrencesRequestInput) -> Self {
        Self {
            tag: 6u8,
            issue_id: i.issue_id,
            limit: i.limit,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueOccurrencesResponseInput {
    pub issue_json: std::string::String,
    pub occurrences_json: Vec<std::string::String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueOccurrencesResponseOutput {
    pub tag: u8,
    pub issue_json: std::string::String,
    pub occurrences_json: Vec<std::string::String>,
}

pub type IssueOccurrencesResponse = IssueOccurrencesResponseOutput;

impl IssueOccurrencesResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(36);
        encoder.write_length(self.issue_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.issue_json.as_bytes());
        encoder.write_length(self.occurrences_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.occurrences_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl IssueOccurrencesResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 36u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 36, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let issue_json_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u32_be()? as usize;
        let mut occurrences_json_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 4));
        for _ in 0..length {
            let item = {
                let length = decoder.read_u32_be()? as usize;
                let bytes = decoder.read_bytes_vec(length)?;
                let text = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
                text
            };
            occurrences_json_.push(item);
        }
        Ok(Self {
            tag: tag_,
            issue_json: issue_json_,
            occurrences_json: occurrences_json_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(36);
        encoder.write_length(self.issue_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.issue_json.as_bytes());
        encoder.write_length(self.occurrences_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.occurrences_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl From<IssueOccurrencesResponseOutput> for IssueOccurrencesResponseInput {
    fn from(o: IssueOccurrencesResponseOutput) -> Self {
        Self {
            issue_json: o.issue_json,
            occurrences_json: o.occurrences_json,
        }
    }
}

impl From<IssueOccurrencesResponseInput> for IssueOccurrencesResponseOutput {
    fn from(i: IssueOccurrencesResponseInput) -> Self {
        Self {
            tag: 36u8,
            issue_json: i.issue_json,
            occurrences_json: i.occurrences_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardListRequestInput {
    pub force_refresh: u8,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardListRequestOutput {
    pub tag: u8,
    pub force_refresh: u8,
}

pub type DashboardListRequest = DashboardListRequestOutput;

impl DashboardListRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(7);
        encoder.write_byte(self.force_refresh);
        Ok(())
    }

}

impl DashboardListRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 7u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 7, got ", tag_)));
        }
        let force_refresh_ = decoder.read_byte()?;
        Ok(Self {
            tag: tag_,
            force_refresh: force_refresh_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(7);
        encoder.write_byte(self.force_refresh);
        Ok(())
    }

}

impl From<DashboardListRequestOutput> for DashboardListRequestInput {
    fn from(o: DashboardListRequestOutput) -> Self {
        Self {
            force_refresh: o.force_refresh,
        }
    }
}

impl From<DashboardListRequestInput> for DashboardListRequestOutput {
    fn from(i: DashboardListRequestInput) -> Self {
        Self {
            tag: 7u8,
            force_refresh: i.force_refresh,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardListResponseInput {
    pub dashboards_json: Vec<std::string::String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardListResponseOutput {
    pub tag: u8,
    pub dashboards_json: Vec<std::string::String>,
}

pub type DashboardListResponse = DashboardListResponseOutput;

impl DashboardListResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(37);
        encoder.write_length(self.dashboards_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.dashboards_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl DashboardListResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 37u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 37, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let mut dashboards_json_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 4));
        for _ in 0..length {
            let item = {
                let length = decoder.read_u32_be()? as usize;
                let bytes = decoder.read_bytes_vec(length)?;
                let text = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
                text
            };
            dashboards_json_.push(item);
        }
        Ok(Self {
            tag: tag_,
            dashboards_json: dashboards_json_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(37);
        encoder.write_length(self.dashboards_json.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.dashboards_json.iter() {
            encoder.write_length(item.len() as u64, 4, Endianness::BigEndian)?;
            encoder.write_slice(item.as_bytes());
        }
        Ok(())
    }

}

impl From<DashboardListResponseOutput> for DashboardListResponseInput {
    fn from(o: DashboardListResponseOutput) -> Self {
        Self {
            dashboards_json: o.dashboards_json,
        }
    }
}

impl From<DashboardListResponseInput> for DashboardListResponseOutput {
    fn from(i: DashboardListResponseInput) -> Self {
        Self {
            tag: 37u8,
            dashboards_json: i.dashboards_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardGetRequestInput {
    pub id: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardGetRequestOutput {
    pub tag: u8,
    pub id: std::string::String,
}

pub type DashboardGetRequest = DashboardGetRequestOutput;

impl DashboardGetRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(8);
        encoder.write_length(self.id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.id.as_bytes());
        Ok(())
    }

}

impl DashboardGetRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 8u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 8, got ", tag_)));
        }
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let id_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            id: id_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(8);
        encoder.write_length(self.id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.id.as_bytes());
        Ok(())
    }

}

impl From<DashboardGetRequestOutput> for DashboardGetRequestInput {
    fn from(o: DashboardGetRequestOutput) -> Self {
        Self {
            id: o.id,
        }
    }
}

impl From<DashboardGetRequestInput> for DashboardGetRequestOutput {
    fn from(i: DashboardGetRequestInput) -> Self {
        Self {
            tag: 8u8,
            id: i.id,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardGetResponseInput {
    pub found: u8,
    pub etag: std::string::String,
    pub dashboard_json: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardGetResponseOutput {
    pub tag: u8,
    pub found: u8,
    pub etag: std::string::String,
    pub dashboard_json: std::string::String,
}

pub type DashboardGetResponse = DashboardGetResponseOutput;

impl DashboardGetResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(38);
        encoder.write_byte(self.found);
        encoder.write_length(self.etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.etag.as_bytes());
        encoder.write_length(self.dashboard_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.dashboard_json.as_bytes());
        Ok(())
    }

}

impl DashboardGetResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 38u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 38, got ", tag_)));
        }
        let found_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let etag_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let dashboard_json_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            found: found_,
            etag: etag_,
            dashboard_json: dashboard_json_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(38);
        encoder.write_byte(self.found);
        encoder.write_length(self.etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.etag.as_bytes());
        encoder.write_length(self.dashboard_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.dashboard_json.as_bytes());
        Ok(())
    }

}

impl From<DashboardGetResponseOutput> for DashboardGetResponseInput {
    fn from(o: DashboardGetResponseOutput) -> Self {
        Self {
            found: o.found,
            etag: o.etag,
            dashboard_json: o.dashboard_json,
        }
    }
}

impl From<DashboardGetResponseInput> for DashboardGetResponseOutput {
    fn from(i: DashboardGetResponseInput) -> Self {
        Self {
            tag: 38u8,
            found: i.found,
            etag: i.etag,
            dashboard_json: i.dashboard_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardPutRequestInput {
    pub id: std::string::String,
    pub expected_etag: std::string::String,
    pub dashboard_json: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardPutRequestOutput {
    pub tag: u8,
    pub id: std::string::String,
    pub expected_etag: std::string::String,
    pub dashboard_json: std::string::String,
}

pub type DashboardPutRequest = DashboardPutRequestOutput;

impl DashboardPutRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(9);
        encoder.write_length(self.id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.id.as_bytes());
        encoder.write_length(self.expected_etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.expected_etag.as_bytes());
        encoder.write_length(self.dashboard_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.dashboard_json.as_bytes());
        Ok(())
    }

}

impl DashboardPutRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 9u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 9, got ", tag_)));
        }
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let id_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let expected_etag_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let dashboard_json_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            id: id_,
            expected_etag: expected_etag_,
            dashboard_json: dashboard_json_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(9);
        encoder.write_length(self.id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.id.as_bytes());
        encoder.write_length(self.expected_etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.expected_etag.as_bytes());
        encoder.write_length(self.dashboard_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.dashboard_json.as_bytes());
        Ok(())
    }

}

impl From<DashboardPutRequestOutput> for DashboardPutRequestInput {
    fn from(o: DashboardPutRequestOutput) -> Self {
        Self {
            id: o.id,
            expected_etag: o.expected_etag,
            dashboard_json: o.dashboard_json,
        }
    }
}

impl From<DashboardPutRequestInput> for DashboardPutRequestOutput {
    fn from(i: DashboardPutRequestInput) -> Self {
        Self {
            tag: 9u8,
            id: i.id,
            expected_etag: i.expected_etag,
            dashboard_json: i.dashboard_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardPutResponseInput {
    pub etag: std::string::String,
    pub dashboard_json: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardPutResponseOutput {
    pub tag: u8,
    pub etag: std::string::String,
    pub dashboard_json: std::string::String,
}

pub type DashboardPutResponse = DashboardPutResponseOutput;

impl DashboardPutResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(39);
        encoder.write_length(self.etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.etag.as_bytes());
        encoder.write_length(self.dashboard_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.dashboard_json.as_bytes());
        Ok(())
    }

}

impl DashboardPutResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 39u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 39, got ", tag_)));
        }
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let etag_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let dashboard_json_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            etag: etag_,
            dashboard_json: dashboard_json_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(39);
        encoder.write_length(self.etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.etag.as_bytes());
        encoder.write_length(self.dashboard_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.dashboard_json.as_bytes());
        Ok(())
    }

}

impl From<DashboardPutResponseOutput> for DashboardPutResponseInput {
    fn from(o: DashboardPutResponseOutput) -> Self {
        Self {
            etag: o.etag,
            dashboard_json: o.dashboard_json,
        }
    }
}

impl From<DashboardPutResponseInput> for DashboardPutResponseOutput {
    fn from(i: DashboardPutResponseInput) -> Self {
        Self {
            tag: 39u8,
            etag: i.etag,
            dashboard_json: i.dashboard_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardDeleteRequestInput {
    pub id: std::string::String,
    pub expected_etag: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardDeleteRequestOutput {
    pub tag: u8,
    pub id: std::string::String,
    pub expected_etag: std::string::String,
}

pub type DashboardDeleteRequest = DashboardDeleteRequestOutput;

impl DashboardDeleteRequestInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(10);
        encoder.write_length(self.id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.id.as_bytes());
        encoder.write_length(self.expected_etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.expected_etag.as_bytes());
        Ok(())
    }

}

impl DashboardDeleteRequestOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 10u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 10, got ", tag_)));
        }
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let id_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let expected_etag_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            id: id_,
            expected_etag: expected_etag_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(10);
        encoder.write_length(self.id.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.id.as_bytes());
        encoder.write_length(self.expected_etag.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.expected_etag.as_bytes());
        Ok(())
    }

}

impl From<DashboardDeleteRequestOutput> for DashboardDeleteRequestInput {
    fn from(o: DashboardDeleteRequestOutput) -> Self {
        Self {
            id: o.id,
            expected_etag: o.expected_etag,
        }
    }
}

impl From<DashboardDeleteRequestInput> for DashboardDeleteRequestOutput {
    fn from(i: DashboardDeleteRequestInput) -> Self {
        Self {
            tag: 10u8,
            id: i.id,
            expected_etag: i.expected_etag,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardDeleteResponseInput {
    pub deleted: u8,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashboardDeleteResponseOutput {
    pub tag: u8,
    pub deleted: u8,
}

pub type DashboardDeleteResponse = DashboardDeleteResponseOutput;

impl DashboardDeleteResponseInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(40);
        encoder.write_byte(self.deleted);
        Ok(())
    }

}

impl DashboardDeleteResponseOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 40u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 40, got ", tag_)));
        }
        let deleted_ = decoder.read_byte()?;
        Ok(Self {
            tag: tag_,
            deleted: deleted_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(40);
        encoder.write_byte(self.deleted);
        Ok(())
    }

}

impl From<DashboardDeleteResponseOutput> for DashboardDeleteResponseInput {
    fn from(o: DashboardDeleteResponseOutput) -> Self {
        Self {
            deleted: o.deleted,
        }
    }
}

impl From<DashboardDeleteResponseInput> for DashboardDeleteResponseOutput {
    fn from(i: DashboardDeleteResponseInput) -> Self {
        Self {
            tag: 40u8,
            deleted: i.deleted,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SchemaMsgInput {
    pub ipc_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SchemaMsgOutput {
    pub tag: u8,
    pub ipc_bytes: Vec<u8>,
}

pub type SchemaMsg = SchemaMsgOutput;

impl SchemaMsgInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(16);
        encoder.write_length(self.ipc_bytes.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.ipc_bytes);
        Ok(())
    }

}

impl SchemaMsgOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 16u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 16, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let ipc_bytes_ = decoder.read_bytes_vec(length)?;
        Ok(Self {
            tag: tag_,
            ipc_bytes: ipc_bytes_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(16);
        encoder.write_length(self.ipc_bytes.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.ipc_bytes);
        Ok(())
    }

}

impl From<SchemaMsgOutput> for SchemaMsgInput {
    fn from(o: SchemaMsgOutput) -> Self {
        Self {
            ipc_bytes: o.ipc_bytes,
        }
    }
}

impl From<SchemaMsgInput> for SchemaMsgOutput {
    fn from(i: SchemaMsgInput) -> Self {
        Self {
            tag: 16u8,
            ipc_bytes: i.ipc_bytes,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchMsgInput {
    pub ipc_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchMsgOutput {
    pub tag: u8,
    pub ipc_bytes: Vec<u8>,
}

pub type BatchMsg = BatchMsgOutput;

impl BatchMsgInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(17);
        encoder.write_length(self.ipc_bytes.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.ipc_bytes);
        Ok(())
    }

}

impl BatchMsgOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 17u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 17, got ", tag_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let ipc_bytes_ = decoder.read_bytes_vec(length)?;
        Ok(Self {
            tag: tag_,
            ipc_bytes: ipc_bytes_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(17);
        encoder.write_length(self.ipc_bytes.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.ipc_bytes);
        Ok(())
    }

}

impl From<BatchMsgOutput> for BatchMsgInput {
    fn from(o: BatchMsgOutput) -> Self {
        Self {
            ipc_bytes: o.ipc_bytes,
        }
    }
}

impl From<BatchMsgInput> for BatchMsgOutput {
    fn from(i: BatchMsgInput) -> Self {
        Self {
            tag: 17u8,
            ipc_bytes: i.ipc_bytes,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResponseSupersededInput {
    pub superseded_attempt: u32,
    pub next_attempt: u32,
    pub reason: u8,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResponseSupersededOutput {
    pub tag: u8,
    pub superseded_attempt: u32,
    pub next_attempt: u32,
    pub reason: u8,
}

pub type ResponseSuperseded = ResponseSupersededOutput;

impl ResponseSupersededInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(18);
        encoder.write_u32_be(self.superseded_attempt);
        encoder.write_u32_be(self.next_attempt);
        encoder.write_byte(self.reason);
        Ok(())
    }

}

impl ResponseSupersededOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 18u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 18, got ", tag_)));
        }
        let superseded_attempt_ = decoder.read_u32_be()?;
        let next_attempt_ = decoder.read_u32_be()?;
        let reason_ = decoder.read_byte()?;
        Ok(Self {
            tag: tag_,
            superseded_attempt: superseded_attempt_,
            next_attempt: next_attempt_,
            reason: reason_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(18);
        encoder.write_u32_be(self.superseded_attempt);
        encoder.write_u32_be(self.next_attempt);
        encoder.write_byte(self.reason);
        Ok(())
    }

}

impl From<ResponseSupersededOutput> for ResponseSupersededInput {
    fn from(o: ResponseSupersededOutput) -> Self {
        Self {
            superseded_attempt: o.superseded_attempt,
            next_attempt: o.next_attempt,
            reason: o.reason,
        }
    }
}

impl From<ResponseSupersededInput> for ResponseSupersededOutput {
    fn from(i: ResponseSupersededInput) -> Self {
        Self {
            tag: 18u8,
            superseded_attempt: i.superseded_attempt,
            next_attempt: i.next_attempt,
            reason: i.reason,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveNodeTiming {
    pub addr: std::string::String,
    pub elapsed_us: u64,
    pub rows: u64,
    pub ok: u8,
}

impl LiveNodeTiming {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.addr.chars().count() as u64, 2, Endianness::BigEndian)?;
        for unit in self.addr.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_u64_be(self.elapsed_us);
        encoder.write_u64_be(self.rows);
        encoder.write_byte(self.ok);
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let addr_: std::string::String = bytes.iter().map(|&b| b as char).collect();
        let elapsed_us_ = decoder.read_u64_be()?;
        let rows_ = decoder.read_u64_be()?;
        let ok_ = decoder.read_byte()?;
        Ok(Self {
            addr: addr_,
            elapsed_us: elapsed_us_,
            rows: rows_,
            ok: ok_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryStatsInput {
    pub server_total_us: u64,
    pub admission_wait_us: u64,
    pub catalog_us: u64,
    pub cache_lookup_us: u64,
    pub live_fetch_us: u64,
    pub register_us: u64,
    pub plan_us: u64,
    pub execute_us: u64,
    pub serialize_us: u64,
    pub write_us: u64,
    pub postings_fetch_us: u64,
    pub bloom_fetch_us: u64,
    pub df_opening_us: u64,
    pub df_scanning_us: u64,
    pub df_compute_us: u64,
    pub cache_hit: u8,
    pub attempts: u32,
    pub blocks_considered: u32,
    pub blocks_scanned: u32,
    pub bytes_scanned: u64,
    pub node_id: std::string::String,
    pub live_nodes: Vec<LiveNodeTiming>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryStatsOutput {
    pub tag: u8,
    pub server_total_us: u64,
    pub admission_wait_us: u64,
    pub catalog_us: u64,
    pub cache_lookup_us: u64,
    pub live_fetch_us: u64,
    pub register_us: u64,
    pub plan_us: u64,
    pub execute_us: u64,
    pub serialize_us: u64,
    pub write_us: u64,
    pub postings_fetch_us: u64,
    pub bloom_fetch_us: u64,
    pub df_opening_us: u64,
    pub df_scanning_us: u64,
    pub df_compute_us: u64,
    pub cache_hit: u8,
    pub attempts: u32,
    pub blocks_considered: u32,
    pub blocks_scanned: u32,
    pub bytes_scanned: u64,
    pub node_id: std::string::String,
    pub live_nodes: Vec<LiveNodeTiming>,
}

pub type QueryStats = QueryStatsOutput;

impl QueryStatsInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(30);
        encoder.write_u64_be(self.server_total_us);
        encoder.write_u64_be(self.admission_wait_us);
        encoder.write_u64_be(self.catalog_us);
        encoder.write_u64_be(self.cache_lookup_us);
        encoder.write_u64_be(self.live_fetch_us);
        encoder.write_u64_be(self.register_us);
        encoder.write_u64_be(self.plan_us);
        encoder.write_u64_be(self.execute_us);
        encoder.write_u64_be(self.serialize_us);
        encoder.write_u64_be(self.write_us);
        encoder.write_u64_be(self.postings_fetch_us);
        encoder.write_u64_be(self.bloom_fetch_us);
        encoder.write_u64_be(self.df_opening_us);
        encoder.write_u64_be(self.df_scanning_us);
        encoder.write_u64_be(self.df_compute_us);
        encoder.write_byte(self.cache_hit);
        encoder.write_u32_be(self.attempts);
        encoder.write_u32_be(self.blocks_considered);
        encoder.write_u32_be(self.blocks_scanned);
        encoder.write_u64_be(self.bytes_scanned);
        encoder.write_length(self.node_id.chars().count() as u64, 2, Endianness::BigEndian)?;
        for unit in self.node_id.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_length(self.live_nodes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.live_nodes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl QueryStatsOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 30u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 30, got ", tag_)));
        }
        let server_total_us_ = decoder.read_u64_be()?;
        let admission_wait_us_ = decoder.read_u64_be()?;
        let catalog_us_ = decoder.read_u64_be()?;
        let cache_lookup_us_ = decoder.read_u64_be()?;
        let live_fetch_us_ = decoder.read_u64_be()?;
        let register_us_ = decoder.read_u64_be()?;
        let plan_us_ = decoder.read_u64_be()?;
        let execute_us_ = decoder.read_u64_be()?;
        let serialize_us_ = decoder.read_u64_be()?;
        let write_us_ = decoder.read_u64_be()?;
        let postings_fetch_us_ = decoder.read_u64_be()?;
        let bloom_fetch_us_ = decoder.read_u64_be()?;
        let df_opening_us_ = decoder.read_u64_be()?;
        let df_scanning_us_ = decoder.read_u64_be()?;
        let df_compute_us_ = decoder.read_u64_be()?;
        let cache_hit_ = decoder.read_byte()?;
        let attempts_ = decoder.read_u32_be()?;
        let blocks_considered_ = decoder.read_u32_be()?;
        let blocks_scanned_ = decoder.read_u32_be()?;
        let bytes_scanned_ = decoder.read_u64_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let node_id_: std::string::String = bytes.iter().map(|&b| b as char).collect();
        let length = decoder.read_u16_be()? as usize;
        let mut live_nodes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 19));
        for _ in 0..length {
            let item = LiveNodeTiming::decode_with_decoder(decoder)?;
            live_nodes_.push(item);
        }
        Ok(Self {
            tag: tag_,
            server_total_us: server_total_us_,
            admission_wait_us: admission_wait_us_,
            catalog_us: catalog_us_,
            cache_lookup_us: cache_lookup_us_,
            live_fetch_us: live_fetch_us_,
            register_us: register_us_,
            plan_us: plan_us_,
            execute_us: execute_us_,
            serialize_us: serialize_us_,
            write_us: write_us_,
            postings_fetch_us: postings_fetch_us_,
            bloom_fetch_us: bloom_fetch_us_,
            df_opening_us: df_opening_us_,
            df_scanning_us: df_scanning_us_,
            df_compute_us: df_compute_us_,
            cache_hit: cache_hit_,
            attempts: attempts_,
            blocks_considered: blocks_considered_,
            blocks_scanned: blocks_scanned_,
            bytes_scanned: bytes_scanned_,
            node_id: node_id_,
            live_nodes: live_nodes_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(30);
        encoder.write_u64_be(self.server_total_us);
        encoder.write_u64_be(self.admission_wait_us);
        encoder.write_u64_be(self.catalog_us);
        encoder.write_u64_be(self.cache_lookup_us);
        encoder.write_u64_be(self.live_fetch_us);
        encoder.write_u64_be(self.register_us);
        encoder.write_u64_be(self.plan_us);
        encoder.write_u64_be(self.execute_us);
        encoder.write_u64_be(self.serialize_us);
        encoder.write_u64_be(self.write_us);
        encoder.write_u64_be(self.postings_fetch_us);
        encoder.write_u64_be(self.bloom_fetch_us);
        encoder.write_u64_be(self.df_opening_us);
        encoder.write_u64_be(self.df_scanning_us);
        encoder.write_u64_be(self.df_compute_us);
        encoder.write_byte(self.cache_hit);
        encoder.write_u32_be(self.attempts);
        encoder.write_u32_be(self.blocks_considered);
        encoder.write_u32_be(self.blocks_scanned);
        encoder.write_u64_be(self.bytes_scanned);
        encoder.write_length(self.node_id.chars().count() as u64, 2, Endianness::BigEndian)?;
        for unit in self.node_id.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_length(self.live_nodes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.live_nodes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<QueryStatsOutput> for QueryStatsInput {
    fn from(o: QueryStatsOutput) -> Self {
        Self {
            server_total_us: o.server_total_us,
            admission_wait_us: o.admission_wait_us,
            catalog_us: o.catalog_us,
            cache_lookup_us: o.cache_lookup_us,
            live_fetch_us: o.live_fetch_us,
            register_us: o.register_us,
            plan_us: o.plan_us,
            execute_us: o.execute_us,
            serialize_us: o.serialize_us,
            write_us: o.write_us,
            postings_fetch_us: o.postings_fetch_us,
            bloom_fetch_us: o.bloom_fetch_us,
            df_opening_us: o.df_opening_us,
            df_scanning_us: o.df_scanning_us,
            df_compute_us: o.df_compute_us,
            cache_hit: o.cache_hit,
            attempts: o.attempts,
            blocks_considered: o.blocks_considered,
            blocks_scanned: o.blocks_scanned,
            bytes_scanned: o.bytes_scanned,
            node_id: o.node_id,
            live_nodes: o.live_nodes,
        }
    }
}

impl From<QueryStatsInput> for QueryStatsOutput {
    fn from(i: QueryStatsInput) -> Self {
        Self {
            tag: 30u8,
            server_total_us: i.server_total_us,
            admission_wait_us: i.admission_wait_us,
            catalog_us: i.catalog_us,
            cache_lookup_us: i.cache_lookup_us,
            live_fetch_us: i.live_fetch_us,
            register_us: i.register_us,
            plan_us: i.plan_us,
            execute_us: i.execute_us,
            serialize_us: i.serialize_us,
            write_us: i.write_us,
            postings_fetch_us: i.postings_fetch_us,
            bloom_fetch_us: i.bloom_fetch_us,
            df_opening_us: i.df_opening_us,
            df_scanning_us: i.df_scanning_us,
            df_compute_us: i.df_compute_us,
            cache_hit: i.cache_hit,
            attempts: i.attempts,
            blocks_considered: i.blocks_considered,
            blocks_scanned: i.blocks_scanned,
            bytes_scanned: i.bytes_scanned,
            node_id: i.node_id,
            live_nodes: i.live_nodes,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EndOfStreamInput {
    pub total_rows: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EndOfStreamOutput {
    pub tag: u8,
    pub total_rows: u64,
}

pub type EndOfStream = EndOfStreamOutput;

impl EndOfStreamInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(31);
        encoder.write_u64_be(self.total_rows);
        Ok(())
    }

}

impl EndOfStreamOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 31u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 31, got ", tag_)));
        }
        let total_rows_ = decoder.read_u64_be()?;
        Ok(Self {
            tag: tag_,
            total_rows: total_rows_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(31);
        encoder.write_u64_be(self.total_rows);
        Ok(())
    }

}

impl From<EndOfStreamOutput> for EndOfStreamInput {
    fn from(o: EndOfStreamOutput) -> Self {
        Self {
            total_rows: o.total_rows,
        }
    }
}

impl From<EndOfStreamInput> for EndOfStreamOutput {
    fn from(i: EndOfStreamInput) -> Self {
        Self {
            tag: 31u8,
            total_rows: i.total_rows,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamErrorInput {
    pub code: u16,
    pub message: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamErrorOutput {
    pub tag: u8,
    pub code: u16,
    pub message: std::string::String,
}

pub type StreamError = StreamErrorOutput;

impl StreamErrorInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(240);
        encoder.write_u16_be(self.code);
        encoder.write_length(self.message.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.message.as_bytes());
        Ok(())
    }

}

impl StreamErrorOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 240u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 240, got ", tag_)));
        }
        let code_ = decoder.read_u16_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let message_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            code: code_,
            message: message_,
        })
    }
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(240);
        encoder.write_u16_be(self.code);
        encoder.write_length(self.message.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.message.as_bytes());
        Ok(())
    }

}

impl From<StreamErrorOutput> for StreamErrorInput {
    fn from(o: StreamErrorOutput) -> Self {
        Self {
            code: o.code,
            message: o.message,
        }
    }
}

impl From<StreamErrorInput> for StreamErrorOutput {
    fn from(i: StreamErrorInput) -> Self {
        Self {
            tag: 240u8,
            code: i.code,
            message: i.message,
        }
    }
}
