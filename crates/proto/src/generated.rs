#![allow(non_camel_case_types)]
#![allow(dead_code)]
#![allow(unreachable_code)]

#[allow(unused_imports)]
use binschema_runtime::{BitStreamEncoder, BitStreamDecoder, Endianness, BitOrder, Result, BinSchemaError, EncodeContext, FieldValue};
#[allow(unused_imports)]
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq)]
pub enum FrameMsg {
    Hello(HelloOutput),
    HelloAck(HelloAckOutput),
    Batch(BatchOutput),
    BatchAck(BatchAckOutput),
    FlowControl(FlowControlOutput),
    AgentStatus(AgentStatusOutput),
    Ping(PingOutput),
    Pong(PongOutput),
    Goodbye(GoodbyeOutput),
    Subscribe(SubscribeOutput),
    TailRecord(TailRecordOutput),
    LiveQuery(LiveQueryOutput),
    LiveBatch(LiveBatchOutput),
    TailSample(TailSampleOutput),
    TailMetricPointV2(TailMetricPointV2Output),
    Error(ErrorOutput),
}

impl FrameMsg {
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
            FrameMsg::Hello(v) => v.encode_into(encoder)?,
            FrameMsg::HelloAck(v) => v.encode_into(encoder)?,
            FrameMsg::Batch(v) => v.encode_into(encoder)?,
            FrameMsg::BatchAck(v) => v.encode_into(encoder)?,
            FrameMsg::FlowControl(v) => v.encode_into(encoder)?,
            FrameMsg::AgentStatus(v) => v.encode_into(encoder)?,
            FrameMsg::Ping(v) => v.encode_into(encoder)?,
            FrameMsg::Pong(v) => v.encode_into(encoder)?,
            FrameMsg::Goodbye(v) => v.encode_into(encoder)?,
            FrameMsg::Subscribe(v) => v.encode_into(encoder)?,
            FrameMsg::TailRecord(v) => v.encode_into(encoder)?,
            FrameMsg::LiveQuery(v) => v.encode_into(encoder)?,
            FrameMsg::LiveBatch(v) => v.encode_into(encoder)?,
            FrameMsg::TailSample(v) => v.encode_into(encoder)?,
            FrameMsg::TailMetricPointV2(v) => v.encode_into(encoder)?,
            FrameMsg::Error(v) => v.encode_into(encoder)?,
        }
        Ok(())
    }

    /// The schema's name for the type of this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            FrameMsg::Hello(_) => "Hello",
            FrameMsg::HelloAck(_) => "HelloAck",
            FrameMsg::Batch(_) => "Batch",
            FrameMsg::BatchAck(_) => "BatchAck",
            FrameMsg::FlowControl(_) => "FlowControl",
            FrameMsg::AgentStatus(_) => "AgentStatus",
            FrameMsg::Ping(_) => "Ping",
            FrameMsg::Pong(_) => "Pong",
            FrameMsg::Goodbye(_) => "Goodbye",
            FrameMsg::Subscribe(_) => "Subscribe",
            FrameMsg::TailRecord(_) => "TailRecord",
            FrameMsg::LiveQuery(_) => "LiveQuery",
            FrameMsg::LiveBatch(_) => "LiveBatch",
            FrameMsg::TailSample(_) => "TailSample",
            FrameMsg::TailMetricPointV2(_) => "TailMetricPointV2",
            FrameMsg::Error(_) => "Error",
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value = decoder.peek_uint8()?;
        if value == 1 {
            return Ok(FrameMsg::Hello(HelloOutput::decode_with_decoder(decoder)?));
        }
        if value == 2 {
            return Ok(FrameMsg::HelloAck(HelloAckOutput::decode_with_decoder(decoder)?));
        }
        if value == 16 {
            return Ok(FrameMsg::Batch(BatchOutput::decode_with_decoder(decoder)?));
        }
        if value == 17 {
            return Ok(FrameMsg::BatchAck(BatchAckOutput::decode_with_decoder(decoder)?));
        }
        if value == 32 {
            return Ok(FrameMsg::FlowControl(FlowControlOutput::decode_with_decoder(decoder)?));
        }
        if value == 33 {
            return Ok(FrameMsg::AgentStatus(AgentStatusOutput::decode_with_decoder(decoder)?));
        }
        if value == 48 {
            return Ok(FrameMsg::Ping(PingOutput::decode_with_decoder(decoder)?));
        }
        if value == 49 {
            return Ok(FrameMsg::Pong(PongOutput::decode_with_decoder(decoder)?));
        }
        if value == 64 {
            return Ok(FrameMsg::Goodbye(GoodbyeOutput::decode_with_decoder(decoder)?));
        }
        if value == 80 {
            return Ok(FrameMsg::Subscribe(SubscribeOutput::decode_with_decoder(decoder)?));
        }
        if value == 81 {
            return Ok(FrameMsg::TailRecord(TailRecordOutput::decode_with_decoder(decoder)?));
        }
        if value == 82 {
            return Ok(FrameMsg::LiveQuery(LiveQueryOutput::decode_with_decoder(decoder)?));
        }
        if value == 83 {
            return Ok(FrameMsg::LiveBatch(LiveBatchOutput::decode_with_decoder(decoder)?));
        }
        if value == 84 {
            return Ok(FrameMsg::TailSample(TailSampleOutput::decode_with_decoder(decoder)?));
        }
        if value == 85 {
            return Ok(FrameMsg::TailMetricPointV2(TailMetricPointV2Output::decode_with_decoder(decoder)?));
        }
        if value == 240 {
            return Ok(FrameMsg::Error(ErrorOutput::decode_with_decoder(decoder)?));
        }
        Err(binschema_runtime::BinSchemaError::InvalidVariant(format!("unknown discriminator value: {}", value)))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetricPointV2Value {
    ScalarPointV2(ScalarPointV2Output),
    HistogramPointV2(HistogramPointV2Output),
    ExponentialHistogramPointV2(ExponentialHistogramPointV2Output),
    SummaryPointV2(SummaryPointV2Output),
}

impl MetricPointV2Value {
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
            MetricPointV2Value::ScalarPointV2(v) => v.encode_into(encoder)?,
            MetricPointV2Value::HistogramPointV2(v) => v.encode_into(encoder)?,
            MetricPointV2Value::ExponentialHistogramPointV2(v) => v.encode_into(encoder)?,
            MetricPointV2Value::SummaryPointV2(v) => v.encode_into(encoder)?,
        }
        Ok(())
    }

    /// The schema's name for the type of this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            MetricPointV2Value::ScalarPointV2(_) => "ScalarPointV2",
            MetricPointV2Value::HistogramPointV2(_) => "HistogramPointV2",
            MetricPointV2Value::ExponentialHistogramPointV2(_) => "ExponentialHistogramPointV2",
            MetricPointV2Value::SummaryPointV2(_) => "SummaryPointV2",
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value = decoder.peek_uint8()?;
        if value == 1 {
            return Ok(MetricPointV2Value::ScalarPointV2(ScalarPointV2Output::decode_with_decoder(decoder)?));
        }
        if value == 2 {
            return Ok(MetricPointV2Value::HistogramPointV2(HistogramPointV2Output::decode_with_decoder(decoder)?));
        }
        if value == 3 {
            return Ok(MetricPointV2Value::ExponentialHistogramPointV2(ExponentialHistogramPointV2Output::decode_with_decoder(decoder)?));
        }
        if value == 4 {
            return Ok(MetricPointV2Value::SummaryPointV2(SummaryPointV2Output::decode_with_decoder(decoder)?));
        }
        Err(binschema_runtime::BinSchemaError::InvalidVariant(format!("unknown discriminator value: {}", value)))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetricNumberV2Value {
    IntegerValueV2(IntegerValueV2Output),
    DoubleValueV2(DoubleValueV2Output),
}

impl MetricNumberV2Value {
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
            MetricNumberV2Value::IntegerValueV2(v) => v.encode_into(encoder)?,
            MetricNumberV2Value::DoubleValueV2(v) => v.encode_into(encoder)?,
        }
        Ok(())
    }

    /// The schema's name for the type of this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            MetricNumberV2Value::IntegerValueV2(_) => "IntegerValueV2",
            MetricNumberV2Value::DoubleValueV2(_) => "DoubleValueV2",
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value = decoder.peek_uint8()?;
        if value == 1 {
            return Ok(MetricNumberV2Value::IntegerValueV2(IntegerValueV2Output::decode_with_decoder(decoder)?));
        }
        if value == 2 {
            return Ok(MetricNumberV2Value::DoubleValueV2(DoubleValueV2Output::decode_with_decoder(decoder)?));
        }
        Err(binschema_runtime::BinSchemaError::InvalidVariant(format!("unknown discriminator value: {}", value)))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetricCountV2Value {
    IntegerCountV2(IntegerCountV2Output),
    FloatCountV2(FloatCountV2Output),
}

impl MetricCountV2Value {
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
            MetricCountV2Value::IntegerCountV2(v) => v.encode_into(encoder)?,
            MetricCountV2Value::FloatCountV2(v) => v.encode_into(encoder)?,
        }
        Ok(())
    }

    /// The schema's name for the type of this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            MetricCountV2Value::IntegerCountV2(_) => "IntegerCountV2",
            MetricCountV2Value::FloatCountV2(_) => "FloatCountV2",
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value = decoder.peek_uint8()?;
        if value == 1 {
            return Ok(MetricCountV2Value::IntegerCountV2(IntegerCountV2Output::decode_with_decoder(decoder)?));
        }
        if value == 2 {
            return Ok(MetricCountV2Value::FloatCountV2(FloatCountV2Output::decode_with_decoder(decoder)?));
        }
        Err(binschema_runtime::BinSchemaError::InvalidVariant(format!("unknown discriminator value: {}", value)))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub msg: FrameMsg,
}

impl Frame {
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
        let msg_ = FrameMsg::decode_with_decoder(decoder)?;
        Ok(Self {
            msg: msg_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HelloInput {
    pub protocol_version: u16,
    pub agent_id: Vec<u8>,
    pub agent_version: std::string::String,
    pub hostname: std::string::String,
    pub signals: u8,
    pub capabilities: u32,
    pub resource_attrs: Vec<LabelPair>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HelloOutput {
    pub tag: u8,
    pub protocol_version: u16,
    pub agent_id: Vec<u8>,
    pub agent_version: std::string::String,
    pub hostname: std::string::String,
    pub signals: u8,
    pub capabilities: u32,
    pub resource_attrs: Vec<LabelPair>,
}

pub type Hello = HelloOutput;

impl HelloInput {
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
        encoder.write_u16_be(self.protocol_version);
        encoder.write_slice(&self.agent_id);
        encoder.write_length(self.agent_version.chars().count() as u64, 1, Endianness::BigEndian)?;
        for unit in self.agent_version.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_length(self.hostname.len() as u64, 1, Endianness::BigEndian)?;
        encoder.write_slice(self.hostname.as_bytes());
        encoder.write_byte(self.signals);
        encoder.write_u32_be(self.capabilities);
        encoder.write_length(self.resource_attrs.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.resource_attrs.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl HelloOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 1u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 1, got ", tag_)));
        }
        let protocol_version_ = decoder.read_u16_be()?;
        let agent_id_ = decoder.read_bytes_vec(16)?;
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let agent_version_: std::string::String = bytes.iter().map(|&b| b as char).collect();
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let hostname_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let signals_ = decoder.read_byte()?;
        let capabilities_ = decoder.read_u32_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut resource_attrs_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            resource_attrs_.push(item);
        }
        Ok(Self {
            tag: tag_,
            protocol_version: protocol_version_,
            agent_id: agent_id_,
            agent_version: agent_version_,
            hostname: hostname_,
            signals: signals_,
            capabilities: capabilities_,
            resource_attrs: resource_attrs_,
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
        encoder.write_u16_be(self.protocol_version);
        encoder.write_slice(&self.agent_id);
        encoder.write_length(self.agent_version.chars().count() as u64, 1, Endianness::BigEndian)?;
        for unit in self.agent_version.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_length(self.hostname.len() as u64, 1, Endianness::BigEndian)?;
        encoder.write_slice(self.hostname.as_bytes());
        encoder.write_byte(self.signals);
        encoder.write_u32_be(self.capabilities);
        encoder.write_length(self.resource_attrs.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.resource_attrs.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<HelloOutput> for HelloInput {
    fn from(o: HelloOutput) -> Self {
        Self {
            protocol_version: o.protocol_version,
            agent_id: o.agent_id,
            agent_version: o.agent_version,
            hostname: o.hostname,
            signals: o.signals,
            capabilities: o.capabilities,
            resource_attrs: o.resource_attrs,
        }
    }
}

impl From<HelloInput> for HelloOutput {
    fn from(i: HelloInput) -> Self {
        Self {
            tag: 1u8,
            protocol_version: i.protocol_version,
            agent_id: i.agent_id,
            agent_version: i.agent_version,
            hostname: i.hostname,
            signals: i.signals,
            capabilities: i.capabilities,
            resource_attrs: i.resource_attrs,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HelloAckInput {
    pub protocol_version: u16,
    pub writer_id: std::string::String,
    pub session_id: u64,
    pub capabilities: u32,
    pub suggested_batch_bytes: u32,
    pub max_batch_bytes: u32,
    pub max_inflight_batches: u16,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HelloAckOutput {
    pub tag: u8,
    pub protocol_version: u16,
    pub writer_id: std::string::String,
    pub session_id: u64,
    pub capabilities: u32,
    pub suggested_batch_bytes: u32,
    pub max_batch_bytes: u32,
    pub max_inflight_batches: u16,
}

pub type HelloAck = HelloAckOutput;

impl HelloAckInput {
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
        encoder.write_u16_be(self.protocol_version);
        encoder.write_length(self.writer_id.chars().count() as u64, 1, Endianness::BigEndian)?;
        for unit in self.writer_id.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_u64_be(self.session_id);
        encoder.write_u32_be(self.capabilities);
        encoder.write_u32_be(self.suggested_batch_bytes);
        encoder.write_u32_be(self.max_batch_bytes);
        encoder.write_u16_be(self.max_inflight_batches);
        Ok(())
    }

}

impl HelloAckOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 2u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 2, got ", tag_)));
        }
        let protocol_version_ = decoder.read_u16_be()?;
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let writer_id_: std::string::String = bytes.iter().map(|&b| b as char).collect();
        let session_id_ = decoder.read_u64_be()?;
        let capabilities_ = decoder.read_u32_be()?;
        let suggested_batch_bytes_ = decoder.read_u32_be()?;
        let max_batch_bytes_ = decoder.read_u32_be()?;
        let max_inflight_batches_ = decoder.read_u16_be()?;
        Ok(Self {
            tag: tag_,
            protocol_version: protocol_version_,
            writer_id: writer_id_,
            session_id: session_id_,
            capabilities: capabilities_,
            suggested_batch_bytes: suggested_batch_bytes_,
            max_batch_bytes: max_batch_bytes_,
            max_inflight_batches: max_inflight_batches_,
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
        encoder.write_u16_be(self.protocol_version);
        encoder.write_length(self.writer_id.chars().count() as u64, 1, Endianness::BigEndian)?;
        for unit in self.writer_id.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        encoder.write_u64_be(self.session_id);
        encoder.write_u32_be(self.capabilities);
        encoder.write_u32_be(self.suggested_batch_bytes);
        encoder.write_u32_be(self.max_batch_bytes);
        encoder.write_u16_be(self.max_inflight_batches);
        Ok(())
    }

}

impl From<HelloAckOutput> for HelloAckInput {
    fn from(o: HelloAckOutput) -> Self {
        Self {
            protocol_version: o.protocol_version,
            writer_id: o.writer_id,
            session_id: o.session_id,
            capabilities: o.capabilities,
            suggested_batch_bytes: o.suggested_batch_bytes,
            max_batch_bytes: o.max_batch_bytes,
            max_inflight_batches: o.max_inflight_batches,
        }
    }
}

impl From<HelloAckInput> for HelloAckOutput {
    fn from(i: HelloAckInput) -> Self {
        Self {
            tag: 2u8,
            protocol_version: i.protocol_version,
            writer_id: i.writer_id,
            session_id: i.session_id,
            capabilities: i.capabilities,
            suggested_batch_bytes: i.suggested_batch_bytes,
            max_batch_bytes: i.max_batch_bytes,
            max_inflight_batches: i.max_inflight_batches,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchInput {
    pub session_id: u64,
    pub batch_id: u64,
    pub signal: u8,
    pub ts_min_unix_nano: u64,
    pub ts_max_unix_nano: u64,
    pub record_count: u32,
    pub compression: u8,
    pub uncompressed_size: u32,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchOutput {
    pub tag: u8,
    pub session_id: u64,
    pub batch_id: u64,
    pub signal: u8,
    pub ts_min_unix_nano: u64,
    pub ts_max_unix_nano: u64,
    pub record_count: u32,
    pub compression: u8,
    pub uncompressed_size: u32,
    pub payload: Vec<u8>,
}

pub type Batch = BatchOutput;

impl BatchInput {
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
        encoder.write_u64_be(self.session_id);
        encoder.write_u64_be(self.batch_id);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.ts_min_unix_nano);
        encoder.write_u64_be(self.ts_max_unix_nano);
        encoder.write_u32_be(self.record_count);
        encoder.write_byte(self.compression);
        encoder.write_u32_be(self.uncompressed_size);
        encoder.write_length(self.payload.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.payload);
        Ok(())
    }

}

impl BatchOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 16u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 16, got ", tag_)));
        }
        let session_id_ = decoder.read_u64_be()?;
        let batch_id_ = decoder.read_u64_be()?;
        let signal_ = decoder.read_byte()?;
        let ts_min_unix_nano_ = decoder.read_u64_be()?;
        let ts_max_unix_nano_ = decoder.read_u64_be()?;
        let record_count_ = decoder.read_u32_be()?;
        let compression_ = decoder.read_byte()?;
        let uncompressed_size_ = decoder.read_u32_be()?;
        let length = decoder.read_u32_be()? as usize;
        let payload_ = decoder.read_bytes_vec(length)?;
        Ok(Self {
            tag: tag_,
            session_id: session_id_,
            batch_id: batch_id_,
            signal: signal_,
            ts_min_unix_nano: ts_min_unix_nano_,
            ts_max_unix_nano: ts_max_unix_nano_,
            record_count: record_count_,
            compression: compression_,
            uncompressed_size: uncompressed_size_,
            payload: payload_,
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
        encoder.write_u64_be(self.session_id);
        encoder.write_u64_be(self.batch_id);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.ts_min_unix_nano);
        encoder.write_u64_be(self.ts_max_unix_nano);
        encoder.write_u32_be(self.record_count);
        encoder.write_byte(self.compression);
        encoder.write_u32_be(self.uncompressed_size);
        encoder.write_length(self.payload.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.payload);
        Ok(())
    }

}

impl From<BatchOutput> for BatchInput {
    fn from(o: BatchOutput) -> Self {
        Self {
            session_id: o.session_id,
            batch_id: o.batch_id,
            signal: o.signal,
            ts_min_unix_nano: o.ts_min_unix_nano,
            ts_max_unix_nano: o.ts_max_unix_nano,
            record_count: o.record_count,
            compression: o.compression,
            uncompressed_size: o.uncompressed_size,
            payload: o.payload,
        }
    }
}

impl From<BatchInput> for BatchOutput {
    fn from(i: BatchInput) -> Self {
        Self {
            tag: 16u8,
            session_id: i.session_id,
            batch_id: i.batch_id,
            signal: i.signal,
            ts_min_unix_nano: i.ts_min_unix_nano,
            ts_max_unix_nano: i.ts_max_unix_nano,
            record_count: i.record_count,
            compression: i.compression,
            uncompressed_size: i.uncompressed_size,
            payload: i.payload,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchAckInput {
    pub session_id: u64,
    pub batch_id: u64,
    pub status: u8,
    pub retry_after_ms: u32,
    pub reason_code: u16,
    pub message: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchAckOutput {
    pub tag: u8,
    pub session_id: u64,
    pub batch_id: u64,
    pub status: u8,
    pub retry_after_ms: u32,
    pub reason_code: u16,
    pub message: std::string::String,
}

pub type BatchAck = BatchAckOutput;

impl BatchAckInput {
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
        encoder.write_u64_be(self.session_id);
        encoder.write_u64_be(self.batch_id);
        encoder.write_byte(self.status);
        encoder.write_u32_be(self.retry_after_ms);
        encoder.write_u16_be(self.reason_code);
        encoder.write_length(self.message.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.message.as_bytes());
        Ok(())
    }

}

impl BatchAckOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 17u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 17, got ", tag_)));
        }
        let session_id_ = decoder.read_u64_be()?;
        let batch_id_ = decoder.read_u64_be()?;
        let status_ = decoder.read_byte()?;
        let retry_after_ms_ = decoder.read_u32_be()?;
        let reason_code_ = decoder.read_u16_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let message_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            session_id: session_id_,
            batch_id: batch_id_,
            status: status_,
            retry_after_ms: retry_after_ms_,
            reason_code: reason_code_,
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
        encoder.write_byte(17);
        encoder.write_u64_be(self.session_id);
        encoder.write_u64_be(self.batch_id);
        encoder.write_byte(self.status);
        encoder.write_u32_be(self.retry_after_ms);
        encoder.write_u16_be(self.reason_code);
        encoder.write_length(self.message.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.message.as_bytes());
        Ok(())
    }

}

impl From<BatchAckOutput> for BatchAckInput {
    fn from(o: BatchAckOutput) -> Self {
        Self {
            session_id: o.session_id,
            batch_id: o.batch_id,
            status: o.status,
            retry_after_ms: o.retry_after_ms,
            reason_code: o.reason_code,
            message: o.message,
        }
    }
}

impl From<BatchAckInput> for BatchAckOutput {
    fn from(i: BatchAckInput) -> Self {
        Self {
            tag: 17u8,
            session_id: i.session_id,
            batch_id: i.batch_id,
            status: i.status,
            retry_after_ms: i.retry_after_ms,
            reason_code: i.reason_code,
            message: i.message,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FlowControlInput {
    pub session_id: u64,
    pub signal: u8,
    pub max_bytes_per_sec: u32,
    pub max_batches_inflight: u16,
    pub valid_for_ms: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FlowControlOutput {
    pub tag: u8,
    pub session_id: u64,
    pub signal: u8,
    pub max_bytes_per_sec: u32,
    pub max_batches_inflight: u16,
    pub valid_for_ms: u32,
}

pub type FlowControl = FlowControlOutput;

impl FlowControlInput {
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
        encoder.write_u64_be(self.session_id);
        encoder.write_byte(self.signal);
        encoder.write_u32_be(self.max_bytes_per_sec);
        encoder.write_u16_be(self.max_batches_inflight);
        encoder.write_u32_be(self.valid_for_ms);
        Ok(())
    }

}

impl FlowControlOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 32u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 32, got ", tag_)));
        }
        let session_id_ = decoder.read_u64_be()?;
        let signal_ = decoder.read_byte()?;
        let max_bytes_per_sec_ = decoder.read_u32_be()?;
        let max_batches_inflight_ = decoder.read_u16_be()?;
        let valid_for_ms_ = decoder.read_u32_be()?;
        Ok(Self {
            tag: tag_,
            session_id: session_id_,
            signal: signal_,
            max_bytes_per_sec: max_bytes_per_sec_,
            max_batches_inflight: max_batches_inflight_,
            valid_for_ms: valid_for_ms_,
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
        encoder.write_u64_be(self.session_id);
        encoder.write_byte(self.signal);
        encoder.write_u32_be(self.max_bytes_per_sec);
        encoder.write_u16_be(self.max_batches_inflight);
        encoder.write_u32_be(self.valid_for_ms);
        Ok(())
    }

}

impl From<FlowControlOutput> for FlowControlInput {
    fn from(o: FlowControlOutput) -> Self {
        Self {
            session_id: o.session_id,
            signal: o.signal,
            max_bytes_per_sec: o.max_bytes_per_sec,
            max_batches_inflight: o.max_batches_inflight,
            valid_for_ms: o.valid_for_ms,
        }
    }
}

impl From<FlowControlInput> for FlowControlOutput {
    fn from(i: FlowControlInput) -> Self {
        Self {
            tag: 32u8,
            session_id: i.session_id,
            signal: i.signal,
            max_bytes_per_sec: i.max_bytes_per_sec,
            max_batches_inflight: i.max_batches_inflight,
            valid_for_ms: i.valid_for_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AgentStatusInput {
    pub session_id: u64,
    pub sequence: u64,
    pub snapshot_json: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AgentStatusOutput {
    pub tag: u8,
    pub session_id: u64,
    pub sequence: u64,
    pub snapshot_json: std::string::String,
}

pub type AgentStatus = AgentStatusOutput;

impl AgentStatusInput {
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
        encoder.write_u64_be(self.session_id);
        encoder.write_u64_be(self.sequence);
        encoder.write_length(self.snapshot_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.snapshot_json.as_bytes());
        Ok(())
    }

}

impl AgentStatusOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 33u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 33, got ", tag_)));
        }
        let session_id_ = decoder.read_u64_be()?;
        let sequence_ = decoder.read_u64_be()?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let snapshot_json_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            session_id: session_id_,
            sequence: sequence_,
            snapshot_json: snapshot_json_,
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
        encoder.write_u64_be(self.session_id);
        encoder.write_u64_be(self.sequence);
        encoder.write_length(self.snapshot_json.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.snapshot_json.as_bytes());
        Ok(())
    }

}

impl From<AgentStatusOutput> for AgentStatusInput {
    fn from(o: AgentStatusOutput) -> Self {
        Self {
            session_id: o.session_id,
            sequence: o.sequence,
            snapshot_json: o.snapshot_json,
        }
    }
}

impl From<AgentStatusInput> for AgentStatusOutput {
    fn from(i: AgentStatusInput) -> Self {
        Self {
            tag: 33u8,
            session_id: i.session_id,
            sequence: i.sequence,
            snapshot_json: i.snapshot_json,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PingInput {
    pub nonce: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PingOutput {
    pub tag: u8,
    pub nonce: u64,
}

pub type Ping = PingOutput;

impl PingInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(48);
        encoder.write_u64_be(self.nonce);
        Ok(())
    }

}

impl PingOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 48u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 48, got ", tag_)));
        }
        let nonce_ = decoder.read_u64_be()?;
        Ok(Self {
            tag: tag_,
            nonce: nonce_,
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
        encoder.write_byte(48);
        encoder.write_u64_be(self.nonce);
        Ok(())
    }

}

impl From<PingOutput> for PingInput {
    fn from(o: PingOutput) -> Self {
        Self {
            nonce: o.nonce,
        }
    }
}

impl From<PingInput> for PingOutput {
    fn from(i: PingInput) -> Self {
        Self {
            tag: 48u8,
            nonce: i.nonce,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PongInput {
    pub nonce: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PongOutput {
    pub tag: u8,
    pub nonce: u64,
}

pub type Pong = PongOutput;

impl PongInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(49);
        encoder.write_u64_be(self.nonce);
        Ok(())
    }

}

impl PongOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 49u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 49, got ", tag_)));
        }
        let nonce_ = decoder.read_u64_be()?;
        Ok(Self {
            tag: tag_,
            nonce: nonce_,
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
        encoder.write_byte(49);
        encoder.write_u64_be(self.nonce);
        Ok(())
    }

}

impl From<PongOutput> for PongInput {
    fn from(o: PongOutput) -> Self {
        Self {
            nonce: o.nonce,
        }
    }
}

impl From<PongInput> for PongOutput {
    fn from(i: PongInput) -> Self {
        Self {
            tag: 49u8,
            nonce: i.nonce,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct GoodbyeInput {
    pub reason_code: u16,
    pub message: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GoodbyeOutput {
    pub tag: u8,
    pub reason_code: u16,
    pub message: std::string::String,
}

pub type Goodbye = GoodbyeOutput;

impl GoodbyeInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(64);
        encoder.write_u16_be(self.reason_code);
        encoder.write_length(self.message.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.message.as_bytes());
        Ok(())
    }

}

impl GoodbyeOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 64u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 64, got ", tag_)));
        }
        let reason_code_ = decoder.read_u16_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let message_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            reason_code: reason_code_,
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
        encoder.write_byte(64);
        encoder.write_u16_be(self.reason_code);
        encoder.write_length(self.message.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.message.as_bytes());
        Ok(())
    }

}

impl From<GoodbyeOutput> for GoodbyeInput {
    fn from(o: GoodbyeOutput) -> Self {
        Self {
            reason_code: o.reason_code,
            message: o.message,
        }
    }
}

impl From<GoodbyeInput> for GoodbyeOutput {
    fn from(i: GoodbyeInput) -> Self {
        Self {
            tag: 64u8,
            reason_code: i.reason_code,
            message: i.message,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ErrorInput {
    pub code: u16,
    pub message: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ErrorOutput {
    pub tag: u8,
    pub code: u16,
    pub message: std::string::String,
}

pub type Error = ErrorOutput;

impl ErrorInput {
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

impl ErrorOutput {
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

impl From<ErrorOutput> for ErrorInput {
    fn from(o: ErrorOutput) -> Self {
        Self {
            code: o.code,
            message: o.message,
        }
    }
}

impl From<ErrorInput> for ErrorOutput {
    fn from(i: ErrorInput) -> Self {
        Self {
            tag: 240u8,
            code: i.code,
            message: i.message,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SubscribeInput {
    pub signal: u8,
    pub matchers: Vec<MatcherSpec>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SubscribeOutput {
    pub tag: u8,
    pub signal: u8,
    pub matchers: Vec<MatcherSpec>,
}

pub type Subscribe = SubscribeOutput;

impl SubscribeInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(80);
        encoder.write_byte(self.signal);
        encoder.write_length(self.matchers.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.matchers.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl SubscribeOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 80u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 80, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let mut matchers_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 2));
        for _ in 0..length {
            let item = MatcherSpec::decode_with_decoder(decoder)?;
            matchers_.push(item);
        }
        Ok(Self {
            tag: tag_,
            signal: signal_,
            matchers: matchers_,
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
        encoder.write_byte(80);
        encoder.write_byte(self.signal);
        encoder.write_length(self.matchers.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.matchers.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<SubscribeOutput> for SubscribeInput {
    fn from(o: SubscribeOutput) -> Self {
        Self {
            signal: o.signal,
            matchers: o.matchers,
        }
    }
}

impl From<SubscribeInput> for SubscribeOutput {
    fn from(i: SubscribeInput) -> Self {
        Self {
            tag: 80u8,
            signal: i.signal,
            matchers: i.matchers,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MatcherSpec {
    pub spec: std::string::String,
}

impl MatcherSpec {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.spec.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.spec.as_bytes());
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let spec_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            spec: spec_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TailRecordInput {
    pub signal: u8,
    pub ts_unix_nano: u64,
    pub severity: u8,
    pub labels: Vec<LabelPair>,
    pub body: std::string::String,
    pub attributes: Vec<LabelPair>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TailRecordOutput {
    pub tag: u8,
    pub signal: u8,
    pub ts_unix_nano: u64,
    pub severity: u8,
    pub labels: Vec<LabelPair>,
    pub body: std::string::String,
    pub attributes: Vec<LabelPair>,
}

pub type TailRecord = TailRecordOutput;

impl TailRecordInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(81);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_byte(self.severity);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.body.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body.as_bytes());
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl TailRecordOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 81u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 81, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let severity_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let body_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        Ok(Self {
            tag: tag_,
            signal: signal_,
            ts_unix_nano: ts_unix_nano_,
            severity: severity_,
            labels: labels_,
            body: body_,
            attributes: attributes_,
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
        encoder.write_byte(81);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_byte(self.severity);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.body.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body.as_bytes());
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<TailRecordOutput> for TailRecordInput {
    fn from(o: TailRecordOutput) -> Self {
        Self {
            signal: o.signal,
            ts_unix_nano: o.ts_unix_nano,
            severity: o.severity,
            labels: o.labels,
            body: o.body,
            attributes: o.attributes,
        }
    }
}

impl From<TailRecordInput> for TailRecordOutput {
    fn from(i: TailRecordInput) -> Self {
        Self {
            tag: 81u8,
            signal: i.signal,
            ts_unix_nano: i.ts_unix_nano,
            severity: i.severity,
            labels: i.labels,
            body: i.body,
            attributes: i.attributes,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TailSampleInput {
    pub signal: u8,
    pub ts_unix_nano: u64,
    pub metric_type: u8,
    pub series_fingerprint: u64,
    pub value: f64,
    pub labels: Vec<LabelPair>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TailSampleOutput {
    pub tag: u8,
    pub signal: u8,
    pub ts_unix_nano: u64,
    pub metric_type: u8,
    pub series_fingerprint: u64,
    pub value: f64,
    pub labels: Vec<LabelPair>,
}

pub type TailSample = TailSampleOutput;

impl TailSampleInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(84);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_byte(self.metric_type);
        encoder.write_u64_be(self.series_fingerprint);
        encoder.write_u64_be((self.value).to_bits());
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl TailSampleOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 84u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 84, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let metric_type_ = decoder.read_byte()?;
        let series_fingerprint_ = decoder.read_u64_be()?;
        let value_ = f64::from_bits(decoder.read_u64_be()?);
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        Ok(Self {
            tag: tag_,
            signal: signal_,
            ts_unix_nano: ts_unix_nano_,
            metric_type: metric_type_,
            series_fingerprint: series_fingerprint_,
            value: value_,
            labels: labels_,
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
        encoder.write_byte(84);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_byte(self.metric_type);
        encoder.write_u64_be(self.series_fingerprint);
        encoder.write_u64_be((self.value).to_bits());
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<TailSampleOutput> for TailSampleInput {
    fn from(o: TailSampleOutput) -> Self {
        Self {
            signal: o.signal,
            ts_unix_nano: o.ts_unix_nano,
            metric_type: o.metric_type,
            series_fingerprint: o.series_fingerprint,
            value: o.value,
            labels: o.labels,
        }
    }
}

impl From<TailSampleInput> for TailSampleOutput {
    fn from(i: TailSampleInput) -> Self {
        Self {
            tag: 84u8,
            signal: i.signal,
            ts_unix_nano: i.ts_unix_nano,
            metric_type: i.metric_type,
            series_fingerprint: i.series_fingerprint,
            value: i.value,
            labels: i.labels,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TailMetricPointV2Input {
    pub signal: u8,
    pub series_fingerprint: u64,
    pub labels: Vec<LabelPair>,
    pub descriptor: MetricDescriptorV2,
    pub point: MetricPointV2,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TailMetricPointV2Output {
    pub tag: u8,
    pub signal: u8,
    pub series_fingerprint: u64,
    pub labels: Vec<LabelPair>,
    pub descriptor: MetricDescriptorV2,
    pub point: MetricPointV2,
}

pub type TailMetricPointV2 = TailMetricPointV2Output;

impl TailMetricPointV2Input {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(85);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.series_fingerprint);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        self.descriptor.encode_into(encoder)?;
        self.point.encode_into(encoder)?;
        Ok(())
    }

}

impl TailMetricPointV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 85u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 85, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let series_fingerprint_ = decoder.read_u64_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        let descriptor_ = MetricDescriptorV2::decode_with_decoder(decoder)?;
        let point_ = MetricPointV2::decode_with_decoder(decoder)?;
        Ok(Self {
            tag: tag_,
            signal: signal_,
            series_fingerprint: series_fingerprint_,
            labels: labels_,
            descriptor: descriptor_,
            point: point_,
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
        encoder.write_byte(85);
        encoder.write_byte(self.signal);
        encoder.write_u64_be(self.series_fingerprint);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        self.descriptor.encode_into(encoder)?;
        self.point.encode_into(encoder)?;
        Ok(())
    }

}

impl From<TailMetricPointV2Output> for TailMetricPointV2Input {
    fn from(o: TailMetricPointV2Output) -> Self {
        Self {
            signal: o.signal,
            series_fingerprint: o.series_fingerprint,
            labels: o.labels,
            descriptor: o.descriptor,
            point: o.point,
        }
    }
}

impl From<TailMetricPointV2Input> for TailMetricPointV2Output {
    fn from(i: TailMetricPointV2Input) -> Self {
        Self {
            tag: 85u8,
            signal: i.signal,
            series_fingerprint: i.series_fingerprint,
            labels: i.labels,
            descriptor: i.descriptor,
            point: i.point,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveQueryInput {
    pub signal: u8,
    pub matchers: Vec<MatcherSpec>,
    pub ts_min_unix_nano: u64,
    pub ts_max_unix_nano: u64,
    pub body_contains: std::string::String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveQueryOutput {
    pub tag: u8,
    pub signal: u8,
    pub matchers: Vec<MatcherSpec>,
    pub ts_min_unix_nano: u64,
    pub ts_max_unix_nano: u64,
    pub body_contains: std::string::String,
}

pub type LiveQuery = LiveQueryOutput;

impl LiveQueryInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(82);
        encoder.write_byte(self.signal);
        encoder.write_length(self.matchers.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.matchers.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_u64_be(self.ts_min_unix_nano);
        encoder.write_u64_be(self.ts_max_unix_nano);
        encoder.write_length(self.body_contains.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body_contains.as_bytes());
        Ok(())
    }

}

impl LiveQueryOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 82u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 82, got ", tag_)));
        }
        let signal_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let mut matchers_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 2));
        for _ in 0..length {
            let item = MatcherSpec::decode_with_decoder(decoder)?;
            matchers_.push(item);
        }
        let ts_min_unix_nano_ = decoder.read_u64_be()?;
        let ts_max_unix_nano_ = decoder.read_u64_be()?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let body_contains_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            tag: tag_,
            signal: signal_,
            matchers: matchers_,
            ts_min_unix_nano: ts_min_unix_nano_,
            ts_max_unix_nano: ts_max_unix_nano_,
            body_contains: body_contains_,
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
        encoder.write_byte(82);
        encoder.write_byte(self.signal);
        encoder.write_length(self.matchers.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.matchers.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_u64_be(self.ts_min_unix_nano);
        encoder.write_u64_be(self.ts_max_unix_nano);
        encoder.write_length(self.body_contains.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body_contains.as_bytes());
        Ok(())
    }

}

impl From<LiveQueryOutput> for LiveQueryInput {
    fn from(o: LiveQueryOutput) -> Self {
        Self {
            signal: o.signal,
            matchers: o.matchers,
            ts_min_unix_nano: o.ts_min_unix_nano,
            ts_max_unix_nano: o.ts_max_unix_nano,
            body_contains: o.body_contains,
        }
    }
}

impl From<LiveQueryInput> for LiveQueryOutput {
    fn from(i: LiveQueryInput) -> Self {
        Self {
            tag: 82u8,
            signal: i.signal,
            matchers: i.matchers,
            ts_min_unix_nano: i.ts_min_unix_nano,
            ts_max_unix_nano: i.ts_max_unix_nano,
            body_contains: i.body_contains,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveBatchInput {
    pub writer_uuid: Vec<u8>,
    pub records: Vec<LiveRecord>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveBatchOutput {
    pub tag: u8,
    pub writer_uuid: Vec<u8>,
    pub records: Vec<LiveRecord>,
}

pub type LiveBatch = LiveBatchOutput;

impl LiveBatchInput {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_byte(83);
        encoder.write_slice(&self.writer_uuid);
        encoder.write_length(self.records.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.records.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl LiveBatchOutput {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 83u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 83, got ", tag_)));
        }
        let writer_uuid_ = decoder.read_bytes_vec(16)?;
        let length = decoder.read_u32_be()? as usize;
        let mut records_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 29));
        for _ in 0..length {
            let item = LiveRecord::decode_with_decoder(decoder)?;
            records_.push(item);
        }
        Ok(Self {
            tag: tag_,
            writer_uuid: writer_uuid_,
            records: records_,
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
        encoder.write_byte(83);
        encoder.write_slice(&self.writer_uuid);
        encoder.write_length(self.records.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.records.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<LiveBatchOutput> for LiveBatchInput {
    fn from(o: LiveBatchOutput) -> Self {
        Self {
            writer_uuid: o.writer_uuid,
            records: o.records,
        }
    }
}

impl From<LiveBatchInput> for LiveBatchOutput {
    fn from(i: LiveBatchInput) -> Self {
        Self {
            tag: 83u8,
            writer_uuid: i.writer_uuid,
            records: i.records,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveRecord {
    pub wal_shard: u32,
    pub wal_seg: u64,
    pub ts_unix_nano: u64,
    pub severity: u8,
    pub labels: Vec<LabelPair>,
    pub body: std::string::String,
    pub attributes: Vec<LabelPair>,
}

impl LiveRecord {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u32_be(self.wal_shard);
        encoder.write_u64_be(self.wal_seg);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_byte(self.severity);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.body.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body.as_bytes());
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let wal_shard_ = decoder.read_u32_be()?;
        let wal_seg_ = decoder.read_u64_be()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let severity_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let body_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        Ok(Self {
            wal_shard: wal_shard_,
            wal_seg: wal_seg_,
            ts_unix_nano: ts_unix_nano_,
            severity: severity_,
            labels: labels_,
            body: body_,
            attributes: attributes_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelPair {
    pub key: std::string::String,
    pub value: std::string::String,
}

impl LabelPair {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.key.len() as u64, 1, Endianness::BigEndian)?;
        encoder.write_slice(self.key.as_bytes());
        encoder.write_length(self.value.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.value.as_bytes());
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let key_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let value_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        Ok(Self {
            key: key_,
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricsBatch {
    pub series: Vec<SeriesDictEntry>,
    pub samples: Vec<MetricSample>,
}

impl MetricsBatch {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.series.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.series.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.samples.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.samples.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u32_be()? as usize;
        let mut series_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 11));
        for _ in 0..length {
            let item = SeriesDictEntry::decode_with_decoder(decoder)?;
            series_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let mut samples_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 24));
        for _ in 0..length {
            let item = MetricSample::decode_with_decoder(decoder)?;
            samples_.push(item);
        }
        Ok(Self {
            series: series_,
            samples: samples_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SeriesDictEntry {
    pub fingerprint: u64,
    pub metric_type: u8,
    pub labels: Vec<LabelPair>,
}

impl SeriesDictEntry {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.fingerprint);
        encoder.write_byte(self.metric_type);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let fingerprint_ = decoder.read_u64_be()?;
        let metric_type_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        Ok(Self {
            fingerprint: fingerprint_,
            metric_type: metric_type_,
            labels: labels_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricSample {
    pub fingerprint: u64,
    pub ts_unix_nano: u64,
    pub value: f64,
}

impl MetricSample {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.fingerprint);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u64_be((self.value).to_bits());
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let fingerprint_ = decoder.read_u64_be()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let value_ = f64::from_bits(decoder.read_u64_be()?);
        Ok(Self {
            fingerprint: fingerprint_,
            ts_unix_nano: ts_unix_nano_,
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogsBatch {
    pub streams: Vec<LogStream>,
}

impl LogsBatch {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.streams.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.streams.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u32_be()? as usize;
        let mut streams_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 14));
        for _ in 0..length {
            let item = LogStream::decode_with_decoder(decoder)?;
            streams_.push(item);
        }
        Ok(Self {
            streams: streams_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogsBatchV2Input {
    pub records: Vec<OpaqueLogRecordV2>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogsBatchV2Output {
    pub magic: u32,
    pub raw_version: u16,
    pub records: Vec<OpaqueLogRecordV2>,
}

pub type LogsBatchV2 = LogsBatchV2Output;

impl LogsBatchV2Input {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u32_be(1397502464);
        encoder.write_u16_be(1);
        encoder.write_length(self.records.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.records.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl LogsBatchV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let magic_ = decoder.read_u32_be()?;
        if magic_ != 1397502464u32 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'magic': expected the constant 1397502464, got ", magic_)));
        }
        let raw_version_ = decoder.read_u16_be()?;
        if raw_version_ != 1u16 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'raw_version': expected the constant 1, got ", raw_version_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let mut records_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 4));
        for _ in 0..length {
            let item = OpaqueLogRecordV2::decode_with_decoder(decoder)?;
            records_.push(item);
        }
        Ok(Self {
            magic: magic_,
            raw_version: raw_version_,
            records: records_,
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
        encoder.write_u32_be(1397502464);
        encoder.write_u16_be(1);
        encoder.write_length(self.records.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.records.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<LogsBatchV2Output> for LogsBatchV2Input {
    fn from(o: LogsBatchV2Output) -> Self {
        Self {
            records: o.records,
        }
    }
}

impl From<LogsBatchV2Input> for LogsBatchV2Output {
    fn from(i: LogsBatchV2Input) -> Self {
        Self {
            magic: 1397502464u32,
            raw_version: 1u16,
            records: i.records,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OpaqueLogRecordV2 {
    pub value: Vec<u8>,
}

impl OpaqueLogRecordV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.value.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.value);
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u32_be()? as usize;
        let value_ = decoder.read_bytes_vec(length)?;
        Ok(Self {
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogStream {
    pub fingerprint: u64,
    pub labels: Vec<LabelPair>,
    pub entries: Vec<LogEntry>,
}

impl LogStream {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.fingerprint);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.entries.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.entries.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let fingerprint_ = decoder.read_u64_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let mut entries_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 15));
        for _ in 0..length {
            let item = LogEntry::decode_with_decoder(decoder)?;
            entries_.push(item);
        }
        Ok(Self {
            fingerprint: fingerprint_,
            labels: labels_,
            entries: entries_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogEntry {
    pub ts_unix_nano: u64,
    pub severity: u8,
    pub body: std::string::String,
    pub attributes: Vec<LabelPair>,
}

impl LogEntry {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_byte(self.severity);
        encoder.write_length(self.body.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(self.body.as_bytes());
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let severity_ = decoder.read_byte()?;
        let length = decoder.read_u32_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let body_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        Ok(Self {
            ts_unix_nano: ts_unix_nano_,
            severity: severity_,
            body: body_,
            attributes: attributes_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TracesBatch {
    pub resources: Vec<ResourceEntry>,
    pub scopes: Vec<ScopeEntry>,
    pub spans: Vec<Span>,
}

impl TracesBatch {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.resources.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.resources.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.scopes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.scopes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.spans.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.spans.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u16_be()? as usize;
        let mut resources_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 2));
        for _ in 0..length {
            let item = ResourceEntry::decode_with_decoder(decoder)?;
            resources_.push(item);
        }
        let length = decoder.read_u16_be()? as usize;
        let mut scopes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 2));
        for _ in 0..length {
            let item = ScopeEntry::decode_with_decoder(decoder)?;
            scopes_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let mut spans_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 56));
        for _ in 0..length {
            let item = Span::decode_with_decoder(decoder)?;
            spans_.push(item);
        }
        Ok(Self {
            resources: resources_,
            scopes: scopes_,
            spans: spans_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResourceEntry {
    pub labels: Vec<LabelPair>,
}

impl ResourceEntry {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        Ok(Self {
            labels: labels_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScopeEntry {
    pub name: std::string::String,
    pub version: std::string::String,
}

impl ScopeEntry {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.name.len() as u64, 1, Endianness::BigEndian)?;
        encoder.write_slice(self.name.as_bytes());
        encoder.write_length(self.version.chars().count() as u64, 1, Endianness::BigEndian)?;
        for unit in self.version.chars().map(|c| c as u8) {
            encoder.write_byte(unit);
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let name_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let version_: std::string::String = bytes.iter().map(|&b| b as char).collect();
        Ok(Self {
            name: name_,
            version: version_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Span {
    pub resource_idx: u16,
    pub scope_idx: u16,
    pub trace_id: Vec<u8>,
    pub span_id: Vec<u8>,
    pub parent_span_id: Option<Vec<u8>>,
    pub name: std::string::String,
    pub kind: u8,
    pub start_unix_nano: u64,
    pub end_unix_nano: u64,
    pub status_code: u8,
    pub status_message: std::string::String,
    pub attributes: Vec<LabelPair>,
    pub events: Vec<SpanEvent>,
    pub links: Vec<SpanLink>,
}

impl Span {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u16_be(self.resource_idx);
        encoder.write_u16_be(self.scope_idx);
        encoder.write_slice(&self.trace_id);
        encoder.write_slice(&self.span_id);
        if let Some(value) = &self.parent_span_id {
            encoder.write_uint8(1);
            encoder.write_slice(value);
        } else {
            encoder.write_uint8(0);
        }
        encoder.write_length(self.name.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.name.as_bytes());
        encoder.write_byte(self.kind);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.end_unix_nano);
        encoder.write_byte(self.status_code);
        encoder.write_length(self.status_message.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.status_message.as_bytes());
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.events.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.events.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.links.len() as u64, 1, Endianness::BigEndian)?;
        for item in self.links.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let resource_idx_ = decoder.read_u16_be()?;
        let scope_idx_ = decoder.read_u16_be()?;
        let trace_id_ = decoder.read_bytes_vec(16)?;
        let span_id_ = decoder.read_bytes_vec(8)?;
        let has_value = decoder.read_uint8()? != 0;
        let parent_span_id_ = if has_value {
            let mut parent_span_id_ = Vec::with_capacity(8);
            for _ in 0..8 {
                let item = decoder.read_uint8()?;
                parent_span_id_.push(item);
            }
            Some(parent_span_id_)
        } else {
            None
        };
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let name_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let kind_ = decoder.read_byte()?;
        let start_unix_nano_ = decoder.read_u64_be()?;
        let end_unix_nano_ = decoder.read_u64_be()?;
        let status_code_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let status_message_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        let length = decoder.read_u16_be()? as usize;
        let mut events_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 11));
        for _ in 0..length {
            let item = SpanEvent::decode_with_decoder(decoder)?;
            events_.push(item);
        }
        let length = decoder.read_byte()? as usize;
        let mut links_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 25));
        for _ in 0..length {
            let item = SpanLink::decode_with_decoder(decoder)?;
            links_.push(item);
        }
        Ok(Self {
            resource_idx: resource_idx_,
            scope_idx: scope_idx_,
            trace_id: trace_id_,
            span_id: span_id_,
            parent_span_id: parent_span_id_,
            name: name_,
            kind: kind_,
            start_unix_nano: start_unix_nano_,
            end_unix_nano: end_unix_nano_,
            status_code: status_code_,
            status_message: status_message_,
            attributes: attributes_,
            events: events_,
            links: links_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpanEvent {
    pub ts_unix_nano: u64,
    pub name: std::string::String,
    pub attributes: Vec<LabelPair>,
}

impl SpanEvent {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_length(self.name.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.name.as_bytes());
        encoder.write_length(self.attributes.len() as u64, 1, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let name_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_byte()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        Ok(Self {
            ts_unix_nano: ts_unix_nano_,
            name: name_,
            attributes: attributes_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpanLink {
    pub trace_id: Vec<u8>,
    pub span_id: Vec<u8>,
    pub attributes: Vec<LabelPair>,
}

impl SpanLink {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_slice(&self.trace_id);
        encoder.write_slice(&self.span_id);
        encoder.write_length(self.attributes.len() as u64, 1, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let trace_id_ = decoder.read_bytes_vec(16)?;
        let span_id_ = decoder.read_bytes_vec(8)?;
        let length = decoder.read_byte()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        Ok(Self {
            trace_id: trace_id_,
            span_id: span_id_,
            attributes: attributes_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProfilesBatch {
    pub samples: Vec<ProfileBlob>,
}

impl ProfilesBatch {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.samples.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.samples.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u32_be()? as usize;
        let mut samples_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 23));
        for _ in 0..length {
            let item = ProfileBlob::decode_with_decoder(decoder)?;
            samples_.push(item);
        }
        Ok(Self {
            samples: samples_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProfileBlob {
    pub ts_unix_nano: u64,
    pub duration_nano: u64,
    pub labels: Vec<LabelPair>,
    pub format: u8,
    pub data: Vec<u8>,
}

impl ProfileBlob {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u64_be(self.duration_nano);
        encoder.write_length(self.labels.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.labels.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_byte(self.format);
        encoder.write_length(self.data.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.data);
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let duration_nano_ = decoder.read_u64_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut labels_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            labels_.push(item);
        }
        let format_ = decoder.read_byte()?;
        let length = decoder.read_u32_be()? as usize;
        let data_ = decoder.read_bytes_vec(length)?;
        Ok(Self {
            ts_unix_nano: ts_unix_nano_,
            duration_nano: duration_nano_,
            labels: labels_,
            format: format_,
            data: data_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DummyBatch {
    pub records: Vec<DummyRecord>,
}

impl DummyBatch {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_length(self.records.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.records.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let length = decoder.read_u32_be()? as usize;
        let mut records_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 14));
        for _ in 0..length {
            let item = DummyRecord::decode_with_decoder(decoder)?;
            records_.push(item);
        }
        Ok(Self {
            records: records_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DummyRecord {
    pub ts_unix_nano: u64,
    pub key: std::string::String,
    pub value: Vec<u8>,
}

impl DummyRecord {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_length(self.key.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.key.as_bytes());
        encoder.write_length(self.value.len() as u64, 4, Endianness::BigEndian)?;
        encoder.write_slice(&self.value);
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let key_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u32_be()? as usize;
        let value_ = decoder.read_bytes_vec(length)?;
        Ok(Self {
            ts_unix_nano: ts_unix_nano_,
            key: key_,
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricsBatchV2Input {
    pub descriptors: Vec<MetricDescriptorV2>,
    pub points: Vec<MetricPointV2>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricsBatchV2Output {
    pub magic: u32,
    pub descriptors: Vec<MetricDescriptorV2>,
    pub points: Vec<MetricPointV2>,
}

pub type MetricsBatchV2 = MetricsBatchV2Output;

impl MetricsBatchV2Input {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u32_be(1397568000);
        encoder.write_length(self.descriptors.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.descriptors.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.points.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.points.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl MetricsBatchV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let magic_ = decoder.read_u32_be()?;
        if magic_ != 1397568000u32 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'magic': expected the constant 1397568000, got ", magic_)));
        }
        let length = decoder.read_u32_be()? as usize;
        let mut descriptors_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 19));
        for _ in 0..length {
            let item = MetricDescriptorV2::decode_with_decoder(decoder)?;
            descriptors_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let mut points_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 38));
        for _ in 0..length {
            let item = MetricPointV2::decode_with_decoder(decoder)?;
            points_.push(item);
        }
        Ok(Self {
            magic: magic_,
            descriptors: descriptors_,
            points: points_,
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
        encoder.write_u32_be(1397568000);
        encoder.write_length(self.descriptors.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.descriptors.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.points.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.points.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<MetricsBatchV2Output> for MetricsBatchV2Input {
    fn from(o: MetricsBatchV2Output) -> Self {
        Self {
            descriptors: o.descriptors,
            points: o.points,
        }
    }
}

impl From<MetricsBatchV2Input> for MetricsBatchV2Output {
    fn from(i: MetricsBatchV2Input) -> Self {
        Self {
            magic: 1397568000u32,
            descriptors: i.descriptors,
            points: i.points,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricDescriptorV2 {
    pub id: u32,
    pub name: std::string::String,
    pub description: std::string::String,
    pub unit: std::string::String,
    pub metric_kind: u8,
    pub temporality: u8,
    pub monotonic: u8,
    pub resource_attrs: Vec<LabelPair>,
    pub scope_name: std::string::String,
    pub scope_version: std::string::String,
    pub scope_attrs: Vec<LabelPair>,
}

impl MetricDescriptorV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u32_be(self.id);
        encoder.write_length(self.name.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.name.as_bytes());
        encoder.write_length(self.description.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.description.as_bytes());
        encoder.write_length(self.unit.len() as u64, 2, Endianness::BigEndian)?;
        encoder.write_slice(self.unit.as_bytes());
        encoder.write_byte(self.metric_kind);
        encoder.write_byte(self.temporality);
        encoder.write_byte(self.monotonic);
        encoder.write_length(self.resource_attrs.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.resource_attrs.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.scope_name.len() as u64, 1, Endianness::BigEndian)?;
        encoder.write_slice(self.scope_name.as_bytes());
        encoder.write_length(self.scope_version.len() as u64, 1, Endianness::BigEndian)?;
        encoder.write_slice(self.scope_version.as_bytes());
        encoder.write_length(self.scope_attrs.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.scope_attrs.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let id_ = decoder.read_u32_be()?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let name_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let description_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let unit_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let metric_kind_ = decoder.read_byte()?;
        let temporality_ = decoder.read_byte()?;
        let monotonic_ = decoder.read_byte()?;
        let length = decoder.read_u16_be()? as usize;
        let mut resource_attrs_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            resource_attrs_.push(item);
        }
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let scope_name_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_byte()? as usize;
        let bytes = decoder.read_bytes_vec(length)?;
        let scope_version_ = std::string::String::from_utf8(bytes).map_err(|_| binschema_runtime::BinSchemaError::InvalidUtf8)?;
        let length = decoder.read_u16_be()? as usize;
        let mut scope_attrs_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            scope_attrs_.push(item);
        }
        Ok(Self {
            id: id_,
            name: name_,
            description: description_,
            unit: unit_,
            metric_kind: metric_kind_,
            temporality: temporality_,
            monotonic: monotonic_,
            resource_attrs: resource_attrs_,
            scope_name: scope_name_,
            scope_version: scope_version_,
            scope_attrs: scope_attrs_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricPointV2 {
    pub value: MetricPointV2Value,
}

impl MetricPointV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        self.value.encode_into(encoder)?;
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value_ = MetricPointV2Value::decode_with_decoder(decoder)?;
        Ok(Self {
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScalarPointV2Input {
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub number: MetricNumberV2,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScalarPointV2Output {
    pub tag: u8,
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub number: MetricNumberV2,
}

pub type ScalarPointV2 = ScalarPointV2Output;

impl ScalarPointV2Input {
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        self.number.encode_into(encoder)?;
        Ok(())
    }

}

impl ScalarPointV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 1u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 1, got ", tag_)));
        }
        let descriptor_id_ = decoder.read_u32_be()?;
        let start_unix_nano_ = decoder.read_u64_be()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let flags_ = decoder.read_u32_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        let length = decoder.read_u16_be()? as usize;
        let mut exemplars_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 43));
        for _ in 0..length {
            let item = MetricExemplarV2::decode_with_decoder(decoder)?;
            exemplars_.push(item);
        }
        let number_ = MetricNumberV2::decode_with_decoder(decoder)?;
        Ok(Self {
            tag: tag_,
            descriptor_id: descriptor_id_,
            start_unix_nano: start_unix_nano_,
            ts_unix_nano: ts_unix_nano_,
            flags: flags_,
            attributes: attributes_,
            exemplars: exemplars_,
            number: number_,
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        self.number.encode_into(encoder)?;
        Ok(())
    }

}

impl From<ScalarPointV2Output> for ScalarPointV2Input {
    fn from(o: ScalarPointV2Output) -> Self {
        Self {
            descriptor_id: o.descriptor_id,
            start_unix_nano: o.start_unix_nano,
            ts_unix_nano: o.ts_unix_nano,
            flags: o.flags,
            attributes: o.attributes,
            exemplars: o.exemplars,
            number: o.number,
        }
    }
}

impl From<ScalarPointV2Input> for ScalarPointV2Output {
    fn from(i: ScalarPointV2Input) -> Self {
        Self {
            tag: 1u8,
            descriptor_id: i.descriptor_id,
            start_unix_nano: i.start_unix_nano,
            ts_unix_nano: i.ts_unix_nano,
            flags: i.flags,
            attributes: i.attributes,
            exemplars: i.exemplars,
            number: i.number,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HistogramPointV2Input {
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub count: u64,
    pub has_sum: u8,
    pub sum: f64,
    pub has_min: u8,
    pub min: f64,
    pub has_max: u8,
    pub max: f64,
    pub explicit_bounds: Vec<f64>,
    pub bucket_counts: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HistogramPointV2Output {
    pub tag: u8,
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub count: u64,
    pub has_sum: u8,
    pub sum: f64,
    pub has_min: u8,
    pub min: f64,
    pub has_max: u8,
    pub max: f64,
    pub explicit_bounds: Vec<f64>,
    pub bucket_counts: Vec<u64>,
}

pub type HistogramPointV2 = HistogramPointV2Output;

impl HistogramPointV2Input {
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_u64_be(self.count);
        encoder.write_byte(self.has_sum);
        encoder.write_u64_be((self.sum).to_bits());
        encoder.write_byte(self.has_min);
        encoder.write_u64_be((self.min).to_bits());
        encoder.write_byte(self.has_max);
        encoder.write_u64_be((self.max).to_bits());
        encoder.write_length(self.explicit_bounds.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.explicit_bounds.iter() {
            encoder.write_u64_be((*item).to_bits());
        }
        encoder.write_length(self.bucket_counts.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.bucket_counts.iter() {
            encoder.write_u64_be(*item);
        }
        Ok(())
    }

}

impl HistogramPointV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 2u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 2, got ", tag_)));
        }
        let descriptor_id_ = decoder.read_u32_be()?;
        let start_unix_nano_ = decoder.read_u64_be()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let flags_ = decoder.read_u32_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        let length = decoder.read_u16_be()? as usize;
        let mut exemplars_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 43));
        for _ in 0..length {
            let item = MetricExemplarV2::decode_with_decoder(decoder)?;
            exemplars_.push(item);
        }
        let count_ = decoder.read_u64_be()?;
        let has_sum_ = decoder.read_byte()?;
        let sum_ = f64::from_bits(decoder.read_u64_be()?);
        let has_min_ = decoder.read_byte()?;
        let min_ = f64::from_bits(decoder.read_u64_be()?);
        let has_max_ = decoder.read_byte()?;
        let max_ = f64::from_bits(decoder.read_u64_be()?);
        let length = decoder.read_u32_be()? as usize;
        let mut explicit_bounds_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 8));
        for _ in 0..length {
            let item = f64::from_bits(decoder.read_u64_be()?);
            explicit_bounds_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let mut bucket_counts_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 8));
        for _ in 0..length {
            let item = decoder.read_u64_be()?;
            bucket_counts_.push(item);
        }
        Ok(Self {
            tag: tag_,
            descriptor_id: descriptor_id_,
            start_unix_nano: start_unix_nano_,
            ts_unix_nano: ts_unix_nano_,
            flags: flags_,
            attributes: attributes_,
            exemplars: exemplars_,
            count: count_,
            has_sum: has_sum_,
            sum: sum_,
            has_min: has_min_,
            min: min_,
            has_max: has_max_,
            max: max_,
            explicit_bounds: explicit_bounds_,
            bucket_counts: bucket_counts_,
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_u64_be(self.count);
        encoder.write_byte(self.has_sum);
        encoder.write_u64_be((self.sum).to_bits());
        encoder.write_byte(self.has_min);
        encoder.write_u64_be((self.min).to_bits());
        encoder.write_byte(self.has_max);
        encoder.write_u64_be((self.max).to_bits());
        encoder.write_length(self.explicit_bounds.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.explicit_bounds.iter() {
            encoder.write_u64_be((*item).to_bits());
        }
        encoder.write_length(self.bucket_counts.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.bucket_counts.iter() {
            encoder.write_u64_be(*item);
        }
        Ok(())
    }

}

impl From<HistogramPointV2Output> for HistogramPointV2Input {
    fn from(o: HistogramPointV2Output) -> Self {
        Self {
            descriptor_id: o.descriptor_id,
            start_unix_nano: o.start_unix_nano,
            ts_unix_nano: o.ts_unix_nano,
            flags: o.flags,
            attributes: o.attributes,
            exemplars: o.exemplars,
            count: o.count,
            has_sum: o.has_sum,
            sum: o.sum,
            has_min: o.has_min,
            min: o.min,
            has_max: o.has_max,
            max: o.max,
            explicit_bounds: o.explicit_bounds,
            bucket_counts: o.bucket_counts,
        }
    }
}

impl From<HistogramPointV2Input> for HistogramPointV2Output {
    fn from(i: HistogramPointV2Input) -> Self {
        Self {
            tag: 2u8,
            descriptor_id: i.descriptor_id,
            start_unix_nano: i.start_unix_nano,
            ts_unix_nano: i.ts_unix_nano,
            flags: i.flags,
            attributes: i.attributes,
            exemplars: i.exemplars,
            count: i.count,
            has_sum: i.has_sum,
            sum: i.sum,
            has_min: i.has_min,
            min: i.min,
            has_max: i.has_max,
            max: i.max,
            explicit_bounds: i.explicit_bounds,
            bucket_counts: i.bucket_counts,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExponentialHistogramPointV2Input {
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub count: MetricCountV2,
    pub has_sum: u8,
    pub sum: f64,
    pub has_min: u8,
    pub min: f64,
    pub has_max: u8,
    pub max: f64,
    pub scale: i32,
    pub zero_threshold: f64,
    pub zero_count: MetricCountV2,
    pub positive: SparseBucketsV2,
    pub negative: SparseBucketsV2,
    pub custom_bounds: Vec<f64>,
    pub reset_hint: u8,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExponentialHistogramPointV2Output {
    pub tag: u8,
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub count: MetricCountV2,
    pub has_sum: u8,
    pub sum: f64,
    pub has_min: u8,
    pub min: f64,
    pub has_max: u8,
    pub max: f64,
    pub scale: i32,
    pub zero_threshold: f64,
    pub zero_count: MetricCountV2,
    pub positive: SparseBucketsV2,
    pub negative: SparseBucketsV2,
    pub custom_bounds: Vec<f64>,
    pub reset_hint: u8,
}

pub type ExponentialHistogramPointV2 = ExponentialHistogramPointV2Output;

impl ExponentialHistogramPointV2Input {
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        self.count.encode_into(encoder)?;
        encoder.write_byte(self.has_sum);
        encoder.write_u64_be((self.sum).to_bits());
        encoder.write_byte(self.has_min);
        encoder.write_u64_be((self.min).to_bits());
        encoder.write_byte(self.has_max);
        encoder.write_u64_be((self.max).to_bits());
        encoder.write_u32_be(self.scale as u32);
        encoder.write_u64_be((self.zero_threshold).to_bits());
        self.zero_count.encode_into(encoder)?;
        self.positive.encode_into(encoder)?;
        self.negative.encode_into(encoder)?;
        encoder.write_length(self.custom_bounds.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.custom_bounds.iter() {
            encoder.write_u64_be((*item).to_bits());
        }
        encoder.write_byte(self.reset_hint);
        Ok(())
    }

}

impl ExponentialHistogramPointV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 3u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 3, got ", tag_)));
        }
        let descriptor_id_ = decoder.read_u32_be()?;
        let start_unix_nano_ = decoder.read_u64_be()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let flags_ = decoder.read_u32_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        let length = decoder.read_u16_be()? as usize;
        let mut exemplars_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 43));
        for _ in 0..length {
            let item = MetricExemplarV2::decode_with_decoder(decoder)?;
            exemplars_.push(item);
        }
        let count_ = MetricCountV2::decode_with_decoder(decoder)?;
        let has_sum_ = decoder.read_byte()?;
        let sum_ = f64::from_bits(decoder.read_u64_be()?);
        let has_min_ = decoder.read_byte()?;
        let min_ = f64::from_bits(decoder.read_u64_be()?);
        let has_max_ = decoder.read_byte()?;
        let max_ = f64::from_bits(decoder.read_u64_be()?);
        let scale_ = decoder.read_u32_be()? as i32;
        let zero_threshold_ = f64::from_bits(decoder.read_u64_be()?);
        let zero_count_ = MetricCountV2::decode_with_decoder(decoder)?;
        let positive_ = SparseBucketsV2::decode_with_decoder(decoder)?;
        let negative_ = SparseBucketsV2::decode_with_decoder(decoder)?;
        let length = decoder.read_u32_be()? as usize;
        let mut custom_bounds_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 8));
        for _ in 0..length {
            let item = f64::from_bits(decoder.read_u64_be()?);
            custom_bounds_.push(item);
        }
        let reset_hint_ = decoder.read_byte()?;
        Ok(Self {
            tag: tag_,
            descriptor_id: descriptor_id_,
            start_unix_nano: start_unix_nano_,
            ts_unix_nano: ts_unix_nano_,
            flags: flags_,
            attributes: attributes_,
            exemplars: exemplars_,
            count: count_,
            has_sum: has_sum_,
            sum: sum_,
            has_min: has_min_,
            min: min_,
            has_max: has_max_,
            max: max_,
            scale: scale_,
            zero_threshold: zero_threshold_,
            zero_count: zero_count_,
            positive: positive_,
            negative: negative_,
            custom_bounds: custom_bounds_,
            reset_hint: reset_hint_,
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        self.count.encode_into(encoder)?;
        encoder.write_byte(self.has_sum);
        encoder.write_u64_be((self.sum).to_bits());
        encoder.write_byte(self.has_min);
        encoder.write_u64_be((self.min).to_bits());
        encoder.write_byte(self.has_max);
        encoder.write_u64_be((self.max).to_bits());
        encoder.write_u32_be(self.scale as u32);
        encoder.write_u64_be((self.zero_threshold).to_bits());
        self.zero_count.encode_into(encoder)?;
        self.positive.encode_into(encoder)?;
        self.negative.encode_into(encoder)?;
        encoder.write_length(self.custom_bounds.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.custom_bounds.iter() {
            encoder.write_u64_be((*item).to_bits());
        }
        encoder.write_byte(self.reset_hint);
        Ok(())
    }

}

impl From<ExponentialHistogramPointV2Output> for ExponentialHistogramPointV2Input {
    fn from(o: ExponentialHistogramPointV2Output) -> Self {
        Self {
            descriptor_id: o.descriptor_id,
            start_unix_nano: o.start_unix_nano,
            ts_unix_nano: o.ts_unix_nano,
            flags: o.flags,
            attributes: o.attributes,
            exemplars: o.exemplars,
            count: o.count,
            has_sum: o.has_sum,
            sum: o.sum,
            has_min: o.has_min,
            min: o.min,
            has_max: o.has_max,
            max: o.max,
            scale: o.scale,
            zero_threshold: o.zero_threshold,
            zero_count: o.zero_count,
            positive: o.positive,
            negative: o.negative,
            custom_bounds: o.custom_bounds,
            reset_hint: o.reset_hint,
        }
    }
}

impl From<ExponentialHistogramPointV2Input> for ExponentialHistogramPointV2Output {
    fn from(i: ExponentialHistogramPointV2Input) -> Self {
        Self {
            tag: 3u8,
            descriptor_id: i.descriptor_id,
            start_unix_nano: i.start_unix_nano,
            ts_unix_nano: i.ts_unix_nano,
            flags: i.flags,
            attributes: i.attributes,
            exemplars: i.exemplars,
            count: i.count,
            has_sum: i.has_sum,
            sum: i.sum,
            has_min: i.has_min,
            min: i.min,
            has_max: i.has_max,
            max: i.max,
            scale: i.scale,
            zero_threshold: i.zero_threshold,
            zero_count: i.zero_count,
            positive: i.positive,
            negative: i.negative,
            custom_bounds: i.custom_bounds,
            reset_hint: i.reset_hint,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SummaryPointV2Input {
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub count: u64,
    pub sum: f64,
    pub quantiles: Vec<QuantileValueV2>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SummaryPointV2Output {
    pub tag: u8,
    pub descriptor_id: u32,
    pub start_unix_nano: u64,
    pub ts_unix_nano: u64,
    pub flags: u32,
    pub attributes: Vec<LabelPair>,
    pub exemplars: Vec<MetricExemplarV2>,
    pub count: u64,
    pub sum: f64,
    pub quantiles: Vec<QuantileValueV2>,
}

pub type SummaryPointV2 = SummaryPointV2Output;

impl SummaryPointV2Input {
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_u64_be(self.count);
        encoder.write_u64_be((self.sum).to_bits());
        encoder.write_length(self.quantiles.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.quantiles.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl SummaryPointV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 4u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 4, got ", tag_)));
        }
        let descriptor_id_ = decoder.read_u32_be()?;
        let start_unix_nano_ = decoder.read_u64_be()?;
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let flags_ = decoder.read_u32_be()?;
        let length = decoder.read_u16_be()? as usize;
        let mut attributes_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            attributes_.push(item);
        }
        let length = decoder.read_u16_be()? as usize;
        let mut exemplars_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 43));
        for _ in 0..length {
            let item = MetricExemplarV2::decode_with_decoder(decoder)?;
            exemplars_.push(item);
        }
        let count_ = decoder.read_u64_be()?;
        let sum_ = f64::from_bits(decoder.read_u64_be()?);
        let length = decoder.read_u16_be()? as usize;
        let mut quantiles_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 16));
        for _ in 0..length {
            let item = QuantileValueV2::decode_with_decoder(decoder)?;
            quantiles_.push(item);
        }
        Ok(Self {
            tag: tag_,
            descriptor_id: descriptor_id_,
            start_unix_nano: start_unix_nano_,
            ts_unix_nano: ts_unix_nano_,
            flags: flags_,
            attributes: attributes_,
            exemplars: exemplars_,
            count: count_,
            sum: sum_,
            quantiles: quantiles_,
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
        encoder.write_u32_be(self.descriptor_id);
        encoder.write_u64_be(self.start_unix_nano);
        encoder.write_u64_be(self.ts_unix_nano);
        encoder.write_u32_be(self.flags);
        encoder.write_length(self.attributes.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.attributes.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_length(self.exemplars.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.exemplars.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_u64_be(self.count);
        encoder.write_u64_be((self.sum).to_bits());
        encoder.write_length(self.quantiles.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.quantiles.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

}

impl From<SummaryPointV2Output> for SummaryPointV2Input {
    fn from(o: SummaryPointV2Output) -> Self {
        Self {
            descriptor_id: o.descriptor_id,
            start_unix_nano: o.start_unix_nano,
            ts_unix_nano: o.ts_unix_nano,
            flags: o.flags,
            attributes: o.attributes,
            exemplars: o.exemplars,
            count: o.count,
            sum: o.sum,
            quantiles: o.quantiles,
        }
    }
}

impl From<SummaryPointV2Input> for SummaryPointV2Output {
    fn from(i: SummaryPointV2Input) -> Self {
        Self {
            tag: 4u8,
            descriptor_id: i.descriptor_id,
            start_unix_nano: i.start_unix_nano,
            ts_unix_nano: i.ts_unix_nano,
            flags: i.flags,
            attributes: i.attributes,
            exemplars: i.exemplars,
            count: i.count,
            sum: i.sum,
            quantiles: i.quantiles,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricNumberV2 {
    pub value: MetricNumberV2Value,
}

impl MetricNumberV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        self.value.encode_into(encoder)?;
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value_ = MetricNumberV2Value::decode_with_decoder(decoder)?;
        Ok(Self {
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricCountV2 {
    pub value: MetricCountV2Value,
}

impl MetricCountV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        self.value.encode_into(encoder)?;
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let value_ = MetricCountV2Value::decode_with_decoder(decoder)?;
        Ok(Self {
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntegerValueV2Input {
    pub value: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntegerValueV2Output {
    pub tag: u8,
    pub value: i64,
}

pub type IntegerValueV2 = IntegerValueV2Output;

impl IntegerValueV2Input {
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
        encoder.write_u64_be(self.value as u64);
        Ok(())
    }

}

impl IntegerValueV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 1u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 1, got ", tag_)));
        }
        let value_ = decoder.read_u64_be()? as i64;
        Ok(Self {
            tag: tag_,
            value: value_,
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
        encoder.write_u64_be(self.value as u64);
        Ok(())
    }

}

impl From<IntegerValueV2Output> for IntegerValueV2Input {
    fn from(o: IntegerValueV2Output) -> Self {
        Self {
            value: o.value,
        }
    }
}

impl From<IntegerValueV2Input> for IntegerValueV2Output {
    fn from(i: IntegerValueV2Input) -> Self {
        Self {
            tag: 1u8,
            value: i.value,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DoubleValueV2Input {
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DoubleValueV2Output {
    pub tag: u8,
    pub value: f64,
}

pub type DoubleValueV2 = DoubleValueV2Output;

impl DoubleValueV2Input {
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
        encoder.write_u64_be((self.value).to_bits());
        Ok(())
    }

}

impl DoubleValueV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 2u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 2, got ", tag_)));
        }
        let value_ = f64::from_bits(decoder.read_u64_be()?);
        Ok(Self {
            tag: tag_,
            value: value_,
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
        encoder.write_u64_be((self.value).to_bits());
        Ok(())
    }

}

impl From<DoubleValueV2Output> for DoubleValueV2Input {
    fn from(o: DoubleValueV2Output) -> Self {
        Self {
            value: o.value,
        }
    }
}

impl From<DoubleValueV2Input> for DoubleValueV2Output {
    fn from(i: DoubleValueV2Input) -> Self {
        Self {
            tag: 2u8,
            value: i.value,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntegerCountV2Input {
    pub value: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntegerCountV2Output {
    pub tag: u8,
    pub value: u64,
}

pub type IntegerCountV2 = IntegerCountV2Output;

impl IntegerCountV2Input {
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
        encoder.write_u64_be(self.value);
        Ok(())
    }

}

impl IntegerCountV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 1u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 1, got ", tag_)));
        }
        let value_ = decoder.read_u64_be()?;
        Ok(Self {
            tag: tag_,
            value: value_,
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
        encoder.write_u64_be(self.value);
        Ok(())
    }

}

impl From<IntegerCountV2Output> for IntegerCountV2Input {
    fn from(o: IntegerCountV2Output) -> Self {
        Self {
            value: o.value,
        }
    }
}

impl From<IntegerCountV2Input> for IntegerCountV2Output {
    fn from(i: IntegerCountV2Input) -> Self {
        Self {
            tag: 1u8,
            value: i.value,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FloatCountV2Input {
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FloatCountV2Output {
    pub tag: u8,
    pub value: f64,
}

pub type FloatCountV2 = FloatCountV2Output;

impl FloatCountV2Input {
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
        encoder.write_u64_be((self.value).to_bits());
        Ok(())
    }

}

impl FloatCountV2Output {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let tag_ = decoder.read_byte()?;
        if tag_ != 2u8 {
            return Err(binschema_runtime::BinSchemaError::InvalidValue(format!("{}{:?}", "Field 'tag': expected the constant 2, got ", tag_)));
        }
        let value_ = f64::from_bits(decoder.read_u64_be()?);
        Ok(Self {
            tag: tag_,
            value: value_,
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
        encoder.write_u64_be((self.value).to_bits());
        Ok(())
    }

}

impl From<FloatCountV2Output> for FloatCountV2Input {
    fn from(o: FloatCountV2Output) -> Self {
        Self {
            value: o.value,
        }
    }
}

impl From<FloatCountV2Input> for FloatCountV2Output {
    fn from(i: FloatCountV2Input) -> Self {
        Self {
            tag: 2u8,
            value: i.value,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SparseBucketsV2 {
    pub offset: i32,
    pub deltas: Vec<i32>,
    pub counts: Vec<MetricCountV2>,
}

impl SparseBucketsV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u32_be(self.offset as u32);
        encoder.write_length(self.deltas.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.deltas.iter() {
            encoder.write_u32_be(*item as u32);
        }
        encoder.write_length(self.counts.len() as u64, 4, Endianness::BigEndian)?;
        for item in self.counts.iter() {
            item.encode_into(encoder)?;
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let offset_ = decoder.read_u32_be()? as i32;
        let length = decoder.read_u32_be()? as usize;
        let mut deltas_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 4));
        for _ in 0..length {
            let item = decoder.read_u32_be()? as i32;
            deltas_.push(item);
        }
        let length = decoder.read_u32_be()? as usize;
        let mut counts_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 9));
        for _ in 0..length {
            let item = MetricCountV2::decode_with_decoder(decoder)?;
            counts_.push(item);
        }
        Ok(Self {
            offset: offset_,
            deltas: deltas_,
            counts: counts_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuantileValueV2 {
    pub quantile: f64,
    pub value: f64,
}

impl QuantileValueV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be((self.quantile).to_bits());
        encoder.write_u64_be((self.value).to_bits());
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let quantile_ = f64::from_bits(decoder.read_u64_be()?);
        let value_ = f64::from_bits(decoder.read_u64_be()?);
        Ok(Self {
            quantile: quantile_,
            value: value_,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricExemplarV2 {
    pub ts_unix_nano: u64,
    pub number: MetricNumberV2,
    pub filtered_attrs: Vec<LabelPair>,
    pub trace_id: Vec<u8>,
    pub span_id: Vec<u8>,
}

impl MetricExemplarV2 {
    pub fn encode_measuring(&self) -> Result<Vec<u8>> {
        self.encode()
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoder = BitStreamEncoder::new(BitOrder::MsbFirst);
        self.encode_into(&mut encoder)?;
        Ok(encoder.finish())
    }

    pub fn encode_into(&self, encoder: &mut BitStreamEncoder) -> Result<()> {
        encoder.write_u64_be(self.ts_unix_nano);
        self.number.encode_into(encoder)?;
        encoder.write_length(self.filtered_attrs.len() as u64, 2, Endianness::BigEndian)?;
        for item in self.filtered_attrs.iter() {
            item.encode_into(encoder)?;
        }
        encoder.write_slice(&self.trace_id);
        encoder.write_slice(&self.span_id);
        Ok(())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = BitStreamDecoder::new(bytes, BitOrder::MsbFirst);
        Self::decode_with_decoder(&mut decoder)
    }

    pub fn decode_with_decoder(decoder: &mut BitStreamDecoder) -> Result<Self> {
        let ts_unix_nano_ = decoder.read_u64_be()?;
        let number_ = MetricNumberV2::decode_with_decoder(decoder)?;
        let length = decoder.read_u16_be()? as usize;
        let mut filtered_attrs_ = Vec::with_capacity(decoder.capacity_hint_sized(length, 3));
        for _ in 0..length {
            let item = LabelPair::decode_with_decoder(decoder)?;
            filtered_attrs_.push(item);
        }
        let trace_id_ = decoder.read_bytes_vec(16)?;
        let span_id_ = decoder.read_bytes_vec(8)?;
        Ok(Self {
            ts_unix_nano: ts_unix_nano_,
            number: number_,
            filtered_attrs: filtered_attrs_,
            trace_id: trace_id_,
            span_id: span_id_,
        })
    }
}
