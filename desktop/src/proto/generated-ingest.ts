// @ts-nocheck — VENDORED binschema-generated output. Do not hand-edit;
// regenerate with scripts/gen-proto-ts.sh. The binschema 0.6.x TS
// generator emits code that does not satisfy our strict tsconfig
// (bare-union variants used as { type, value }, cross-class private
// access, unused locals). Runtime behaviour is correct; only the
// emitted static types are at fault. Tracked upstream in binschema.

import { BitStreamEncoder, Endianness } from "./bit-stream.js";
import { SeekableBitStreamDecoder } from "./seekable-bit-stream.js";
import { createReader } from "./binary-reader.js";
import { crc32 } from "./crc32.js";
import { BinSchemaError, ErrorCode } from "./errors.js";

/**
 * Top-level discriminated union of all messages. Peek-discriminated on the message-type byte; each variant struct begins with a const-tagged uint8 that matches the discriminator.
 */
export interface FrameInput {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 16
   * - Hello (when value === 0x01)
   * - HelloAck (when value === 0x02)
   * - Batch (when value === 0x10)
   * - BatchAck (when value === 0x11)
   * - FlowControl (when value === 0x20)
   * - AgentStatus (when value === 0x21)
   * - Ping (when value === 0x30)
   * - Pong (when value === 0x31)
   * - Goodbye (when value === 0x40)
   * - Subscribe (when value === 0x50)
   * - TailRecord (when value === 0x51)
   * - LiveQuery (when value === 0x52)
   * - LiveBatch (when value === 0x53)
   * - TailSample (when value === 0x54)
   * - TailMetricPointV2 (when value === 0x55)
   * - Error (when value === 0xF0)
   */
  msg: { type: 'Hello'; value: HelloInput } | { type: 'HelloAck'; value: HelloAckInput } | { type: 'Batch'; value: BatchInput } | { type: 'BatchAck'; value: BatchAckInput } | { type: 'FlowControl'; value: FlowControlInput } | { type: 'AgentStatus'; value: AgentStatusInput } | { type: 'Ping'; value: PingInput } | { type: 'Pong'; value: PongInput } | { type: 'Goodbye'; value: GoodbyeInput } | { type: 'Subscribe'; value: SubscribeInput } | { type: 'TailRecord'; value: TailRecordInput } | { type: 'LiveQuery'; value: LiveQueryInput } | { type: 'LiveBatch'; value: LiveBatchInput } | { type: 'TailSample'; value: TailSampleInput } | { type: 'TailMetricPointV2'; value: TailMetricPointV2Input } | { type: 'Error'; value: Error_Input };
}

/**
 * Top-level discriminated union of all messages. Peek-discriminated on the message-type byte; each variant struct begins with a const-tagged uint8 that matches the discriminator.
 */
export interface FrameOutput {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 16
   * - Hello (when value === 0x01)
   * - HelloAck (when value === 0x02)
   * - Batch (when value === 0x10)
   * - BatchAck (when value === 0x11)
   * - FlowControl (when value === 0x20)
   * - AgentStatus (when value === 0x21)
   * - Ping (when value === 0x30)
   * - Pong (when value === 0x31)
   * - Goodbye (when value === 0x40)
   * - Subscribe (when value === 0x50)
   * - TailRecord (when value === 0x51)
   * - LiveQuery (when value === 0x52)
   * - LiveBatch (when value === 0x53)
   * - TailSample (when value === 0x54)
   * - TailMetricPointV2 (when value === 0x55)
   * - Error (when value === 0xF0)
   */
  msg: { type: 'Hello'; value: HelloOutput } | { type: 'HelloAck'; value: HelloAckOutput } | { type: 'Batch'; value: BatchOutput } | { type: 'BatchAck'; value: BatchAckOutput } | { type: 'FlowControl'; value: FlowControlOutput } | { type: 'AgentStatus'; value: AgentStatusOutput } | { type: 'Ping'; value: PingOutput } | { type: 'Pong'; value: PongOutput } | { type: 'Goodbye'; value: GoodbyeOutput } | { type: 'Subscribe'; value: SubscribeOutput } | { type: 'TailRecord'; value: TailRecordOutput } | { type: 'LiveQuery'; value: LiveQueryOutput } | { type: 'LiveBatch'; value: LiveBatchOutput } | { type: 'TailSample'; value: TailSampleOutput } | { type: 'TailMetricPointV2'; value: TailMetricPointV2Output } | { type: 'Error'; value: Error_Output };
}

export type Frame = FrameOutput;

/**
 * Variant tags for Frame.msg
 */
export const enum FrameMsgVariant {
  Hello = 'Hello',
  HelloAck = 'HelloAck',
  Batch = 'Batch',
  BatchAck = 'BatchAck',
  FlowControl = 'FlowControl',
  AgentStatus = 'AgentStatus',
  Ping = 'Ping',
  Pong = 'Pong',
  Goodbye = 'Goodbye',
  Subscribe = 'Subscribe',
  TailRecord = 'TailRecord',
  LiveQuery = 'LiveQuery',
  LiveBatch = 'LiveBatch',
  TailSample = 'TailSample',
  TailMetricPointV2 = 'TailMetricPointV2',
  Error = 'Error',
}

export class FrameEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: FrameInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: FrameInput): void {
    if (value.msg.type === 'Hello') {
      const encoder_value = new HelloEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'HelloAck') {
      const encoder_value = new HelloAckEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'Batch') {
      const encoder_value = new BatchEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'BatchAck') {
      const encoder_value = new BatchAckEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'FlowControl') {
      const encoder_value = new FlowControlEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'AgentStatus') {
      const encoder_value = new AgentStatusEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'Ping') {
      const encoder_value = new PingEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'Pong') {
      const encoder_value = new PongEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'Goodbye') {
      const encoder_value = new GoodbyeEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'Subscribe') {
      const encoder_value = new SubscribeEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'TailRecord') {
      const encoder_value = new TailRecordEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'LiveQuery') {
      const encoder_value = new LiveQueryEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'LiveBatch') {
      const encoder_value = new LiveBatchEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'TailSample') {
      const encoder_value = new TailSampleEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'TailMetricPointV2') {
      const encoder_value = new TailMetricPointV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'Error') {
      const encoder_value = new Error_Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type: ${(value.msg as any).type}`);
    }
  }

  /**
   * Calculate the encoded size of a Frame value.
   */
  calculateSize(value: FrameInput): number {
    let size = 0;
    if (value.msg.type === 'Hello') {
      size += new HelloEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'HelloAck') {
      size += new HelloAckEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'Batch') {
      size += new BatchEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'BatchAck') {
      size += new BatchAckEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'FlowControl') {
      size += new FlowControlEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'AgentStatus') {
      size += new AgentStatusEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'Ping') {
      size += new PingEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'Pong') {
      size += new PongEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'Goodbye') {
      size += new GoodbyeEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'Subscribe') {
      size += new SubscribeEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'TailRecord') {
      size += new TailRecordEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'LiveQuery') {
      size += new LiveQueryEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'LiveBatch') {
      size += new LiveBatchEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'TailSample') {
      size += new TailSampleEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'TailMetricPointV2') {
      size += new TailMetricPointV2Encoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'Error') {
      size += new Error_Encoder().calculateSize(value.msg.value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type for msg: ${(value.msg as any).type}`);
    }
    return size;
  }
}

export class FrameDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): FrameOutput {
    const value: any = {};

    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new HelloDecoder(this.inputBytes, value));
        value.msg = { type: 'Hello', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new HelloAckDecoder(this.inputBytes, value));
        value.msg = { type: 'HelloAck', value: decodedValue };
      } else if (discriminator === 16) {
        const decodedValue = this.decodeWith(new BatchDecoder(this.inputBytes, value));
        value.msg = { type: 'Batch', value: decodedValue };
      } else if (discriminator === 17) {
        const decodedValue = this.decodeWith(new BatchAckDecoder(this.inputBytes, value));
        value.msg = { type: 'BatchAck', value: decodedValue };
      } else if (discriminator === 32) {
        const decodedValue = this.decodeWith(new FlowControlDecoder(this.inputBytes, value));
        value.msg = { type: 'FlowControl', value: decodedValue };
      } else if (discriminator === 33) {
        const decodedValue = this.decodeWith(new AgentStatusDecoder(this.inputBytes, value));
        value.msg = { type: 'AgentStatus', value: decodedValue };
      } else if (discriminator === 48) {
        const decodedValue = this.decodeWith(new PingDecoder(this.inputBytes, value));
        value.msg = { type: 'Ping', value: decodedValue };
      } else if (discriminator === 49) {
        const decodedValue = this.decodeWith(new PongDecoder(this.inputBytes, value));
        value.msg = { type: 'Pong', value: decodedValue };
      } else if (discriminator === 64) {
        const decodedValue = this.decodeWith(new GoodbyeDecoder(this.inputBytes, value));
        value.msg = { type: 'Goodbye', value: decodedValue };
      } else if (discriminator === 80) {
        const decodedValue = this.decodeWith(new SubscribeDecoder(this.inputBytes, value));
        value.msg = { type: 'Subscribe', value: decodedValue };
      } else if (discriminator === 81) {
        const decodedValue = this.decodeWith(new TailRecordDecoder(this.inputBytes, value));
        value.msg = { type: 'TailRecord', value: decodedValue };
      } else if (discriminator === 82) {
        const decodedValue = this.decodeWith(new LiveQueryDecoder(this.inputBytes, value));
        value.msg = { type: 'LiveQuery', value: decodedValue };
      } else if (discriminator === 83) {
        const decodedValue = this.decodeWith(new LiveBatchDecoder(this.inputBytes, value));
        value.msg = { type: 'LiveBatch', value: decodedValue };
      } else if (discriminator === 84) {
        const decodedValue = this.decodeWith(new TailSampleDecoder(this.inputBytes, value));
        value.msg = { type: 'TailSample', value: decodedValue };
      } else if (discriminator === 85) {
        const decodedValue = this.decodeWith(new TailMetricPointV2Decoder(this.inputBytes, value));
        value.msg = { type: 'TailMetricPointV2', value: decodedValue };
      } else if (discriminator === 240) {
        const decodedValue = this.decodeWith(new Error_Decoder(this.inputBytes, value));
        value.msg = { type: 'Error', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    return value;
  }
}

/**
 * First message from agent. Identifies agent, advertises capabilities, and lists the signals it intends to send. Sent exactly once at connection open.
 */
export interface HelloInput {
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  protocol_version: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  agent_id: number[];
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint8
   */
  agent_version: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  hostname: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signals: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  resource_attrs: LabelPairInput[];
}

/**
 * First message from agent. Identifies agent, advertises capabilities, and lists the signals it intends to send. Sent exactly once at connection open.
 */
export interface HelloOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  protocol_version: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  agent_id: number[];
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint8
   */
  agent_version: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  hostname: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signals: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  resource_attrs: LabelPairOutput[];
}

export type Hello = HelloOutput;

export class HelloEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: HelloInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: HelloInput): void {
    this.writeUint8(1);
    this.writeUint16(value.protocol_version, "big_endian");
    // Validate fixed-length array
    if (value.agent_id.length !== 16) {
      throw new Error(`Array 'agent_id' must have exactly 16 elements, got ${value.agent_id.length}`);
    }
    for (let value_agent_id__iter_index = 0; value_agent_id__iter_index < value.agent_id.length; value_agent_id__iter_index++) {
      const value_agent_id__iter = value.agent_id[value_agent_id__iter_index];
      this.writeUint8(value_agent_id__iter);
    }
    const value_agent_version_bytes = Array.from(value.agent_version, c => c.charCodeAt(0));
    this.writeLength(value_agent_version_bytes.length, "uint8", "big_endian");
    for (const byte of value_agent_version_bytes) {
      this.writeUint8(byte);
    }
    const value_hostname_bytes = new globalThis.TextEncoder().encode(value.hostname);
    this.writeLength(value_hostname_bytes.length, "uint8", "big_endian");
    for (const byte of value_hostname_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint8(value.signals);
    this.writeUint32(value.capabilities, "big_endian");
    this.writeLength(value.resource_attrs.length, "uint16", "big_endian");
    for (let value_resource_attrs__iter_index = 0; value_resource_attrs__iter_index < value.resource_attrs.length; value_resource_attrs__iter_index++) {
      const value_resource_attrs__iter = value.resource_attrs[value_resource_attrs__iter_index];
      const encoder_value_resource_attrs__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_resource_attrs__iter);
      encoder_value_resource_attrs__iter.encodeContent(value_resource_attrs__iter);
      this.endNested(encoder_value_resource_attrs__iter);
    }
  }

  /**
   * Calculate the encoded size of a Hello value.
   */
  calculateSize(value: HelloInput): number {
    let size = 0;
    size += 3; // tag (const) + protocol_version
    size += value.agent_id.length;
    size += value.agent_version.length;
    size += 1; // agent_version length prefix (uint8)
    size += new globalThis.TextEncoder().encode(value.hostname).length;
    size += 6; // hostname length prefix (uint8) + signals + capabilities
    {
      const resource_attrs_encoder = new LabelPairEncoder();
      for (const resource_attrs_item of value.resource_attrs) {
        size += resource_attrs_encoder.calculateSize(resource_attrs_item);
      }
    }
    size += 2; // resource_attrs length prefix (uint16)
    return size;
  }
}

export class HelloDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): HelloOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 1) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 1, got " + value.tag);
    }
    value.protocol_version = this.readUint16("big_endian");
    value.agent_id = [];
    for (let i = 0; i < 16; i++) {
      let agent_id__iter: any;
      agent_id__iter = this.readUint8();
      value.agent_id.push(agent_id__iter);
    }
    const agent_version_length = this.readUint8();
    value.agent_version = this.decodeText(this.readBytesSlice(agent_version_length), "ascii", "big_endian");
    const hostname_length = this.readUint8();
    value.hostname = this.decodeText(this.readBytesSlice(hostname_length), "utf8", "big_endian");
    value.signals = this.readUint8();
    value.capabilities = this.readUint32("big_endian");
    value.resource_attrs = [];
    const resource_attrs_length = this.readUint16("big_endian");
    const resource_attrs_length_checked = this.checkItemCount(resource_attrs_length, 24);
    for (let i = 0; i < resource_attrs_length_checked; i++) {
      let resource_attrs__iter: any;
      resource_attrs__iter = {};
      const resource_attrs__iter_key_length = this.readUint8();
      resource_attrs__iter.key = this.decodeText(this.readBytesSlice(resource_attrs__iter_key_length), "utf8", "big_endian");
      const resource_attrs__iter_value_length = this.readUint16("big_endian");
      resource_attrs__iter.value = this.decodeText(this.readBytesSlice(resource_attrs__iter_value_length), "utf8", "big_endian");
      value.resource_attrs.push(resource_attrs__iter);
    }
    return value;
  }
}

/**
 * Server's response to Hello. Confirms protocol version, returns the server's writer_id and a session_id valid for the lifetime of this connection.
 */
export interface HelloAckInput {
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  protocol_version: number;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint8
   */
  writer_id: string;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  suggested_batch_bytes: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  max_batch_bytes: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  max_inflight_batches: number;
}

/**
 * Server's response to Hello. Confirms protocol version, returns the server's writer_id and a session_id valid for the lifetime of this connection.
 */
export interface HelloAckOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  protocol_version: number;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint8
   */
  writer_id: string;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  suggested_batch_bytes: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  max_batch_bytes: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  max_inflight_batches: number;
}

export type HelloAck = HelloAckOutput;

export class HelloAckEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: HelloAckInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: HelloAckInput): void {
    this.writeUint8(2);
    this.writeUint16(value.protocol_version, "big_endian");
    const value_writer_id_bytes = Array.from(value.writer_id, c => c.charCodeAt(0));
    this.writeLength(value_writer_id_bytes.length, "uint8", "big_endian");
    for (const byte of value_writer_id_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint64(value.session_id, "big_endian");
    this.writeUint32(value.capabilities, "big_endian");
    this.writeUint32(value.suggested_batch_bytes, "big_endian");
    this.writeUint32(value.max_batch_bytes, "big_endian");
    this.writeUint16(value.max_inflight_batches, "big_endian");
  }

  /**
   * Calculate the encoded size of a HelloAck value.
   */
  calculateSize(value: HelloAckInput): number {
    let size = 0;
    size += 3; // tag (const) + protocol_version
    size += value.writer_id.length;
    size += 23; // writer_id length prefix (uint8) + session_id + capabilities + suggested_batch_bytes + max_batch_bytes + max_inflight_batches
    return size;
  }
}

export class HelloAckDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): HelloAckOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 2) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 2, got " + value.tag);
    }
    value.protocol_version = this.readUint16("big_endian");
    const writer_id_length = this.readUint8();
    value.writer_id = this.decodeText(this.readBytesSlice(writer_id_length), "ascii", "big_endian");
    value.session_id = this.readUint64("big_endian");
    value.capabilities = this.readUint32("big_endian");
    value.suggested_batch_bytes = this.readUint32("big_endian");
    value.max_batch_bytes = this.readUint32("big_endian");
    value.max_inflight_batches = this.readUint16("big_endian");
    return value;
  }
}

/**
 * A compressed, signal-specific batch of records. The payload, after decompression, is a SignalBatch variant.
 */
export interface BatchInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  batch_id: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  record_count: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  compression: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  uncompressed_size: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  payload: number[];
}

/**
 * A compressed, signal-specific batch of records. The payload, after decompression, is a SignalBatch variant.
 */
export interface BatchOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  batch_id: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  record_count: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  compression: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  uncompressed_size: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  payload: number[];
}

export type Batch = BatchOutput;

export class BatchEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: BatchInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: BatchInput): void {
    this.writeUint8(16);
    this.writeUint64(value.session_id, "big_endian");
    this.writeUint64(value.batch_id, "big_endian");
    this.writeUint8(value.signal);
    this.writeUint64(value.ts_min_unix_nano, "big_endian");
    this.writeUint64(value.ts_max_unix_nano, "big_endian");
    this.writeUint32(value.record_count, "big_endian");
    this.writeUint8(value.compression);
    this.writeUint32(value.uncompressed_size, "big_endian");
    this.writeLength(value.payload.length, "uint32", "big_endian");
    for (let value_payload__iter_index = 0; value_payload__iter_index < value.payload.length; value_payload__iter_index++) {
      const value_payload__iter = value.payload[value_payload__iter_index];
      this.writeUint8(value_payload__iter);
    }
  }

  /**
   * Calculate the encoded size of a Batch value.
   */
  calculateSize(value: BatchInput): number {
    let size = 0;
    size += 43; // tag (const) + session_id + batch_id + signal + ts_min_unix_nano + ts_max_unix_nano + record_count + compression + uncompressed_size
    size += value.payload.length;
    size += 4; // payload length prefix (uint32)
    return size;
  }
}

export class BatchDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): BatchOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 16) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 16, got " + value.tag);
    }
    value.session_id = this.readUint64("big_endian");
    value.batch_id = this.readUint64("big_endian");
    value.signal = this.readUint8();
    value.ts_min_unix_nano = this.readUint64("big_endian");
    value.ts_max_unix_nano = this.readUint64("big_endian");
    value.record_count = this.readUint32("big_endian");
    value.compression = this.readUint8();
    value.uncompressed_size = this.readUint32("big_endian");
    value.payload = [];
    const payload_length = this.readUint32("big_endian");
    const payload_length_checked = this.checkItemCount(payload_length, 8);
    for (let i = 0; i < payload_length_checked; i++) {
      let payload__iter: any;
      payload__iter = this.readUint8();
      value.payload.push(payload__iter);
    }
    return value;
  }
}

/**
 * Server's response per Batch. Either accepted (durable in WAL), throttled (slow down before retrying), or rejected (do not retry).
 */
export interface BatchAckInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  batch_id: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  status: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  retry_after_ms: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  reason_code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  message: string;
}

/**
 * Server's response per Batch. Either accepted (durable in WAL), throttled (slow down before retrying), or rejected (do not retry).
 */
export interface BatchAckOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  batch_id: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  status: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  retry_after_ms: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  reason_code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  message: string;
}

export type BatchAck = BatchAckOutput;

export class BatchAckEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: BatchAckInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: BatchAckInput): void {
    this.writeUint8(17);
    this.writeUint64(value.session_id, "big_endian");
    this.writeUint64(value.batch_id, "big_endian");
    this.writeUint8(value.status);
    this.writeUint32(value.retry_after_ms, "big_endian");
    this.writeUint16(value.reason_code, "big_endian");
    const value_message_bytes = new globalThis.TextEncoder().encode(value.message);
    this.writeLength(value_message_bytes.length, "uint16", "big_endian");
    for (const byte of value_message_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a BatchAck value.
   */
  calculateSize(value: BatchAckInput): number {
    let size = 0;
    size += 24; // tag (const) + session_id + batch_id + status + retry_after_ms + reason_code
    size += new globalThis.TextEncoder().encode(value.message).length;
    size += 2; // message length prefix (uint16)
    return size;
  }
}

export class BatchAckDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): BatchAckOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 17) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 17, got " + value.tag);
    }
    value.session_id = this.readUint64("big_endian");
    value.batch_id = this.readUint64("big_endian");
    value.status = this.readUint8();
    value.retry_after_ms = this.readUint32("big_endian");
    value.reason_code = this.readUint16("big_endian");
    const message_length = this.readUint16("big_endian");
    value.message = this.decodeText(this.readBytesSlice(message_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Asynchronous server-to-agent rate hint, per signal.
 */
export interface FlowControlInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  max_bytes_per_sec: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  max_batches_inflight: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  valid_for_ms: number;
}

/**
 * Asynchronous server-to-agent rate hint, per signal.
 */
export interface FlowControlOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  max_bytes_per_sec: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  max_batches_inflight: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  valid_for_ms: number;
}

export type FlowControl = FlowControlOutput;

export class FlowControlEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: FlowControlInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: FlowControlInput): void {
    this.writeUint8(32);
    this.writeUint64(value.session_id, "big_endian");
    this.writeUint8(value.signal);
    this.writeUint32(value.max_bytes_per_sec, "big_endian");
    this.writeUint16(value.max_batches_inflight, "big_endian");
    this.writeUint32(value.valid_for_ms, "big_endian");
  }

  /**
   * Calculate the encoded size of a FlowControl value.
   */
  calculateSize(_value: FlowControlInput): number {
    return 20; // tag (const) + session_id + signal + max_bytes_per_sec + max_batches_inflight + valid_for_ms
  }
}

export class FlowControlDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): FlowControlOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 32) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 32, got " + value.tag);
    }
    value.session_id = this.readUint64("big_endian");
    value.signal = this.readUint8();
    value.max_bytes_per_sec = this.readUint32("big_endian");
    value.max_batches_inflight = this.readUint16("big_endian");
    value.valid_for_ms = this.readUint32("big_endian");
    return value;
  }
}

/**
 * Best-effort agent-to-ingester operational status. Sent only when HelloAck advertises CAP_AGENT_STATUS. The server validates the live session, canonicalizes the JSON StatusSnapshot against Hello identity, and relays it to the fleet registry without acknowledging it.
 */
export interface AgentStatusInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  sequence: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  snapshot_json: string;
}

/**
 * Best-effort agent-to-ingester operational status. Sent only when HelloAck advertises CAP_AGENT_STATUS. The server validates the live session, canonicalizes the JSON StatusSnapshot against Hello identity, and relays it to the fleet registry without acknowledging it.
 */
export interface AgentStatusOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  session_id: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  sequence: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  snapshot_json: string;
}

export type AgentStatus = AgentStatusOutput;

export class AgentStatusEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: AgentStatusInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: AgentStatusInput): void {
    this.writeUint8(33);
    this.writeUint64(value.session_id, "big_endian");
    this.writeUint64(value.sequence, "big_endian");
    const value_snapshot_json_bytes = new globalThis.TextEncoder().encode(value.snapshot_json);
    this.writeLength(value_snapshot_json_bytes.length, "uint32", "big_endian");
    for (const byte of value_snapshot_json_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a AgentStatus value.
   */
  calculateSize(value: AgentStatusInput): number {
    let size = 0;
    size += 17; // tag (const) + session_id + sequence
    size += new globalThis.TextEncoder().encode(value.snapshot_json).length;
    size += 4; // snapshot_json length prefix (uint32)
    return size;
  }
}

export class AgentStatusDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): AgentStatusOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 33) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 33, got " + value.tag);
    }
    value.session_id = this.readUint64("big_endian");
    value.sequence = this.readUint64("big_endian");
    const snapshot_json_length = this.readUint32("big_endian");
    value.snapshot_json = this.decodeText(this.readBytesSlice(snapshot_json_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Keepalive request. Either side may send.
 */
export interface PingInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  nonce: bigint;
}

/**
 * Keepalive request. Either side may send.
 */
export interface PingOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  nonce: bigint;
}

export type Ping = PingOutput;

export class PingEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: PingInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: PingInput): void {
    this.writeUint8(48);
    this.writeUint64(value.nonce, "big_endian");
  }

  /**
   * Calculate the encoded size of a Ping value.
   */
  calculateSize(_value: PingInput): number {
    return 9; // tag (const) + nonce
  }
}

export class PingDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): PingOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 48) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 48, got " + value.tag);
    }
    value.nonce = this.readUint64("big_endian");
    return value;
  }
}

/**
 * Keepalive response. Echoes the Ping nonce.
 */
export interface PongInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  nonce: bigint;
}

/**
 * Keepalive response. Echoes the Ping nonce.
 */
export interface PongOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  nonce: bigint;
}

export type Pong = PongOutput;

export class PongEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: PongInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: PongInput): void {
    this.writeUint8(49);
    this.writeUint64(value.nonce, "big_endian");
  }

  /**
   * Calculate the encoded size of a Pong value.
   */
  calculateSize(_value: PongInput): number {
    return 9; // tag (const) + nonce
  }
}

export class PongDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): PongOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 49) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 49, got " + value.tag);
    }
    value.nonce = this.readUint64("big_endian");
    return value;
  }
}

/**
 * Graceful close request. Either side may send.
 */
export interface GoodbyeInput {
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  reason_code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  message: string;
}

/**
 * Graceful close request. Either side may send.
 */
export interface GoodbyeOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  reason_code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  message: string;
}

export type Goodbye = GoodbyeOutput;

export class GoodbyeEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: GoodbyeInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: GoodbyeInput): void {
    this.writeUint8(64);
    this.writeUint16(value.reason_code, "big_endian");
    const value_message_bytes = new globalThis.TextEncoder().encode(value.message);
    this.writeLength(value_message_bytes.length, "uint16", "big_endian");
    for (const byte of value_message_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a Goodbye value.
   */
  calculateSize(value: GoodbyeInput): number {
    let size = 0;
    size += 3; // tag (const) + reason_code
    size += new globalThis.TextEncoder().encode(value.message).length;
    size += 2; // message length prefix (uint16)
    return size;
  }
}

export class GoodbyeDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): GoodbyeOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 64) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 64, got " + value.tag);
    }
    value.reason_code = this.readUint16("big_endian");
    const message_length = this.readUint16("big_endian");
    value.message = this.decodeText(this.readBytesSlice(message_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Protocol-level error. Receiving an Error closes the connection.
 */
export interface Error_Input {
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  message: string;
}

/**
 * Protocol-level error. Receiving an Error closes the connection.
 */
export interface Error_Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  message: string;
}

export type Error_ = Error_Output;

export class Error_Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: Error_Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: Error_Input): void {
    this.writeUint8(240);
    this.writeUint16(value.code, "big_endian");
    const value_message_bytes = new globalThis.TextEncoder().encode(value.message);
    this.writeLength(value_message_bytes.length, "uint16", "big_endian");
    for (const byte of value_message_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a Error_ value.
   */
  calculateSize(value: Error_Input): number {
    let size = 0;
    size += 3; // tag (const) + code
    size += new globalThis.TextEncoder().encode(value.message).length;
    size += 2; // message length prefix (uint16)
    return size;
  }
}

export class Error_Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): Error_Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 240) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 240, got " + value.tag);
    }
    value.code = this.readUint16("big_endian");
    const message_length = this.readUint16("big_endian");
    value.message = this.decodeText(this.readBytesSlice(message_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Live-tail subscription request (scry tail, D-050). After the Hello handshake a tail client sends this to switch the connection into server-push mode: the server sprays matching records back down the same connection until the client closes it. The reply frame depends on `signal`: Logs (2) yields TailRecord, Metrics (1) yields TailSample (D-065). Best-effort — records may be dropped under load; there is no ack and no durability.
 */
export interface SubscribeInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  matchers: MatcherSpecInput[];
}

/**
 * Live-tail subscription request (scry tail, D-050). After the Hello handshake a tail client sends this to switch the connection into server-push mode: the server sprays matching records back down the same connection until the client closes it. The reply frame depends on `signal`: Logs (2) yields TailRecord, Metrics (1) yields TailSample (D-065). Best-effort — records may be dropped under load; there is no ack and no durability.
 */
export interface SubscribeOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  matchers: MatcherSpecOutput[];
}

export type Subscribe = SubscribeOutput;

export class SubscribeEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SubscribeInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SubscribeInput): void {
    this.writeUint8(80);
    this.writeUint8(value.signal);
    this.writeLength(value.matchers.length, "uint16", "big_endian");
    for (let value_matchers__iter_index = 0; value_matchers__iter_index < value.matchers.length; value_matchers__iter_index++) {
      const value_matchers__iter = value.matchers[value_matchers__iter_index];
      const encoder_value_matchers__iter = new MatcherSpecEncoder();
      this.beginNested(encoder_value_matchers__iter);
      encoder_value_matchers__iter.encodeContent(value_matchers__iter);
      this.endNested(encoder_value_matchers__iter);
    }
  }

  /**
   * Calculate the encoded size of a Subscribe value.
   */
  calculateSize(value: SubscribeInput): number {
    let size = 0;
    size += 2; // tag (const) + signal
    {
      const matchers_encoder = new MatcherSpecEncoder();
      for (const matchers_item of value.matchers) {
        size += matchers_encoder.calculateSize(matchers_item);
      }
    }
    size += 2; // matchers length prefix (uint16)
    return size;
  }
}

export class SubscribeDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SubscribeOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 80) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 80, got " + value.tag);
    }
    value.signal = this.readUint8();
    value.matchers = [];
    const matchers_length = this.readUint16("big_endian");
    const matchers_length_checked = this.checkItemCount(matchers_length, 16);
    for (let i = 0; i < matchers_length_checked; i++) {
      let matchers__iter: any;
      matchers__iter = {};
      const matchers__iter_spec_length = this.readUint16("big_endian");
      matchers__iter.spec = this.decodeText(this.readBytesSlice(matchers__iter_spec_length), "utf8", "big_endian");
      value.matchers.push(matchers__iter);
    }
    return value;
  }
}

/**
 * One Prometheus-style label matcher spec string (key=value | key!=value | key=~regex | key!~regex), parsed server-side by scry-match. ANDed with the others in a Subscribe.
 */
export interface MatcherSpecInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  spec: string;
}

/**
 * One Prometheus-style label matcher spec string (key=value | key!=value | key=~regex | key!~regex), parsed server-side by scry-match. ANDed with the others in a Subscribe.
 */
export interface MatcherSpecOutput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  spec: string;
}

export type MatcherSpec = MatcherSpecOutput;

export class MatcherSpecEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MatcherSpecInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MatcherSpecInput): void {
    const value_spec_bytes = new globalThis.TextEncoder().encode(value.spec);
    this.writeLength(value_spec_bytes.length, "uint16", "big_endian");
    for (const byte of value_spec_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a MatcherSpec value.
   */
  calculateSize(value: MatcherSpecInput): number {
    let size = 0;
    size += new globalThis.TextEncoder().encode(value.spec).length;
    size += 2; // spec length prefix (uint16)
    return size;
  }
}

export class MatcherSpecDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MatcherSpecOutput {
    const value: any = {};

    const spec_length = this.readUint16("big_endian");
    value.spec = this.decodeText(this.readBytesSlice(spec_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Server-to-client push of one LOG record matching a live-tail Subscribe (signal = Logs): the stream labels, entry timestamp/severity/body, and per-entry attributes. Metrics use the sibling TailSample frame instead of widening this one, so a logs tail carries no bytes it does not use. Fire-and-forget; the client never acks.
 */
export interface TailRecordInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  severity: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
}

/**
 * Server-to-client push of one LOG record matching a live-tail Subscribe (signal = Logs): the stream labels, entry timestamp/severity/body, and per-entry attributes. Metrics use the sibling TailSample frame instead of widening this one, so a logs tail carries no bytes it does not use. Fire-and-forget; the client never acks.
 */
export interface TailRecordOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  severity: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
}

export type TailRecord = TailRecordOutput;

export class TailRecordEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: TailRecordInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: TailRecordInput): void {
    this.writeUint8(81);
    this.writeUint8(value.signal);
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint8(value.severity);
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
    const value_body_bytes = new globalThis.TextEncoder().encode(value.body);
    this.writeLength(value_body_bytes.length, "uint32", "big_endian");
    for (const byte of value_body_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
  }

  /**
   * Calculate the encoded size of a TailRecord value.
   */
  calculateSize(value: TailRecordInput): number {
    let size = 0;
    size += 11; // tag (const) + signal + ts_unix_nano + severity
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 2; // labels length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.body).length;
    size += 4; // body length prefix (uint32)
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    return size;
  }
}

export class TailRecordDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): TailRecordOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 81) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 81, got " + value.tag);
    }
    value.signal = this.readUint8();
    value.ts_unix_nano = this.readUint64("big_endian");
    value.severity = this.readUint8();
    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    const body_length = this.readUint32("big_endian");
    value.body = this.decodeText(this.readBytesSlice(body_length), "utf8", "big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    return value;
  }
}

/**
 * Server-to-client push of one METRIC sample matching a live-tail Subscribe (signal = Metrics, D-065) — the TailRecord sibling for a signal whose record is a float, not a body. `series_fingerprint` is the server's own xxh3-64 over the sorted labels, carried so a client can line a live line up with a stored series (the UI chart groups on exactly this column) without re-deriving it. `metric_type` mirrors SeriesDictEntry.metric_type. `labels` repeats per sample, as it does per TailRecord: a tail is bounded by its drop-on-full channel, not by its encoding. Fire-and-forget; the client never acks.
 */
export interface TailSampleInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  metric_type: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  series_fingerprint: bigint;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
}

/**
 * Server-to-client push of one METRIC sample matching a live-tail Subscribe (signal = Metrics, D-065) — the TailRecord sibling for a signal whose record is a float, not a body. `series_fingerprint` is the server's own xxh3-64 over the sorted labels, carried so a client can line a live line up with a stored series (the UI chart groups on exactly this column) without re-deriving it. `metric_type` mirrors SeriesDictEntry.metric_type. `labels` repeats per sample, as it does per TailRecord: a tail is bounded by its drop-on-full channel, not by its encoding. Fire-and-forget; the client never acks.
 */
export interface TailSampleOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  metric_type: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  series_fingerprint: bigint;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
}

export type TailSample = TailSampleOutput;

export class TailSampleEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: TailSampleInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: TailSampleInput): void {
    this.writeUint8(84);
    this.writeUint8(value.signal);
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint8(value.metric_type);
    this.writeUint64(value.series_fingerprint, "big_endian");
    this.writeFloat64(value.value, "big_endian");
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
  }

  /**
   * Calculate the encoded size of a TailSample value.
   */
  calculateSize(value: TailSampleInput): number {
    let size = 0;
    size += 27; // tag (const) + signal + ts_unix_nano + metric_type + series_fingerprint + value
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 2; // labels length prefix (uint16)
    return size;
  }
}

export class TailSampleDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): TailSampleOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 84) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 84, got " + value.tag);
    }
    value.signal = this.readUint8();
    value.ts_unix_nano = this.readUint64("big_endian");
    value.metric_type = this.readUint8();
    value.series_fingerprint = this.readUint64("big_endian");
    value.value = this.readFloat64("big_endian");
    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    return value;
  }
}

/**
 * Capability-gated, self-contained structured metric tail point. Descriptor repetition makes best-effort frame drops safe.
 */
export interface TailMetricPointV2Input {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  series_fingerprint: bigint;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
  /**
   * Batch-local metric identity and common OpenTelemetry/Prometheus metadata.
   */
  descriptor: MetricDescriptorV2Input;
  /**
   * A tagged canonical metric point. Tag 1 scalar, 2 explicit histogram, 3 exponential/native histogram, 4 summary.
   */
  point: MetricPointV2Input;
}

/**
 * Capability-gated, self-contained structured metric tail point. Descriptor repetition makes best-effort frame drops safe.
 */
export interface TailMetricPointV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  series_fingerprint: bigint;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
  /**
   * Batch-local metric identity and common OpenTelemetry/Prometheus metadata.
   */
  descriptor: MetricDescriptorV2Output;
  /**
   * A tagged canonical metric point. Tag 1 scalar, 2 explicit histogram, 3 exponential/native histogram, 4 summary.
   */
  point: MetricPointV2Output;
}

export type TailMetricPointV2 = TailMetricPointV2Output;

export class TailMetricPointV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: TailMetricPointV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: TailMetricPointV2Input): void {
    this.writeUint8(85);
    this.writeUint8(value.signal);
    this.writeUint64(value.series_fingerprint, "big_endian");
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
    const encoder_descriptor = new MetricDescriptorV2Encoder();
    this.beginNested(encoder_descriptor);
    encoder_descriptor.encodeContent(value.descriptor);
    this.endNested(encoder_descriptor);
    const encoder_point = new MetricPointV2Encoder();
    this.beginNested(encoder_point);
    encoder_point.encodeContent(value.point);
    this.endNested(encoder_point);
  }

  /**
   * Calculate the encoded size of a TailMetricPointV2 value.
   */
  calculateSize(value: TailMetricPointV2Input): number {
    let size = 0;
    size += 10; // tag (const) + signal + series_fingerprint
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 2; // labels length prefix (uint16)
    size += new MetricDescriptorV2Encoder().calculateSize(value.descriptor); // descriptor
    size += new MetricPointV2Encoder().calculateSize(value.point); // point
    return size;
  }
}

export class TailMetricPointV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): TailMetricPointV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 85) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 85, got " + value.tag);
    }
    value.signal = this.readUint8();
    value.series_fingerprint = this.readUint64("big_endian");
    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    value.descriptor = {};
    value.descriptor.id = this.readUint32("big_endian");
    const descriptor_name_length = this.readUint16("big_endian");
    value.descriptor.name = this.decodeText(this.readBytesSlice(descriptor_name_length), "utf8", "big_endian");
    const descriptor_description_length = this.readUint16("big_endian");
    value.descriptor.description = this.decodeText(this.readBytesSlice(descriptor_description_length), "utf8", "big_endian");
    const descriptor_unit_length = this.readUint16("big_endian");
    value.descriptor.unit = this.decodeText(this.readBytesSlice(descriptor_unit_length), "utf8", "big_endian");
    value.descriptor.metric_kind = this.readUint8();
    value.descriptor.temporality = this.readUint8();
    value.descriptor.monotonic = this.readUint8();
    value.descriptor.resource_attrs = [];
    const descriptor_resource_attrs_length = this.readUint16("big_endian");
    const descriptor_resource_attrs_length_checked = this.checkItemCount(descriptor_resource_attrs_length, 24);
    for (let i = 0; i < descriptor_resource_attrs_length_checked; i++) {
      let descriptor_resource_attrs__iter: any;
      descriptor_resource_attrs__iter = {};
      const descriptor_resource_attrs__iter_key_length = this.readUint8();
      descriptor_resource_attrs__iter.key = this.decodeText(this.readBytesSlice(descriptor_resource_attrs__iter_key_length), "utf8", "big_endian");
      const descriptor_resource_attrs__iter_value_length = this.readUint16("big_endian");
      descriptor_resource_attrs__iter.value = this.decodeText(this.readBytesSlice(descriptor_resource_attrs__iter_value_length), "utf8", "big_endian");
      value.descriptor.resource_attrs.push(descriptor_resource_attrs__iter);
    }
    const descriptor_scope_name_length = this.readUint8();
    value.descriptor.scope_name = this.decodeText(this.readBytesSlice(descriptor_scope_name_length), "utf8", "big_endian");
    const descriptor_scope_version_length = this.readUint8();
    value.descriptor.scope_version = this.decodeText(this.readBytesSlice(descriptor_scope_version_length), "utf8", "big_endian");
    value.descriptor.scope_attrs = [];
    const descriptor_scope_attrs_length = this.readUint16("big_endian");
    const descriptor_scope_attrs_length_checked = this.checkItemCount(descriptor_scope_attrs_length, 24);
    for (let i = 0; i < descriptor_scope_attrs_length_checked; i++) {
      let descriptor_scope_attrs__iter: any;
      descriptor_scope_attrs__iter = {};
      const descriptor_scope_attrs__iter_key_length = this.readUint8();
      descriptor_scope_attrs__iter.key = this.decodeText(this.readBytesSlice(descriptor_scope_attrs__iter_key_length), "utf8", "big_endian");
      const descriptor_scope_attrs__iter_value_length = this.readUint16("big_endian");
      descriptor_scope_attrs__iter.value = this.decodeText(this.readBytesSlice(descriptor_scope_attrs__iter_value_length), "utf8", "big_endian");
      value.descriptor.scope_attrs.push(descriptor_scope_attrs__iter);
    }
    value.point = {};
    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new ScalarPointV2Decoder(this.inputBytes, value.point));
        value.point.value = { type: 'ScalarPointV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new HistogramPointV2Decoder(this.inputBytes, value.point));
        value.point.value = { type: 'HistogramPointV2', value: decodedValue };
      } else if (discriminator === 3) {
        const decodedValue = this.decodeWith(new ExponentialHistogramPointV2Decoder(this.inputBytes, value.point));
        value.point.value = { type: 'ExponentialHistogramPointV2', value: decodedValue };
      } else if (discriminator === 4) {
        const decodedValue = this.decodeWith(new SummaryPointV2Decoder(this.inputBytes, value.point));
        value.point.value = { type: 'SummaryPointV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    return value;
  }
}

/**
 * Merged-query live snapshot request (D-054). The query daemon sends this to each discovered ingester on its ingest port after the Hello handshake: 'return your retained recent records for `signal` matching these predicates.' The ingester replies with exactly one LiveBatch, then the connection is done. Logs only in v1. ts_min_unix_nano = 0 means no lower bound; ts_max_unix_nano = 0 means no upper bound; body_contains empty means no substring filter. matchers are ANDed (scry-match).
 */
export interface LiveQueryInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  matchers: MatcherSpecInput[];
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max_unix_nano: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body_contains: string;
}

/**
 * Merged-query live snapshot request (D-054). The query daemon sends this to each discovered ingester on its ingest port after the Hello handshake: 'return your retained recent records for `signal` matching these predicates.' The ingester replies with exactly one LiveBatch, then the connection is done. Logs only in v1. ts_min_unix_nano = 0 means no lower bound; ts_max_unix_nano = 0 means no upper bound; body_contains empty means no substring filter. matchers are ANDed (scry-match).
 */
export interface LiveQueryOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  matchers: MatcherSpecOutput[];
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max_unix_nano: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body_contains: string;
}

export type LiveQuery = LiveQueryOutput;

export class LiveQueryEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LiveQueryInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LiveQueryInput): void {
    this.writeUint8(82);
    this.writeUint8(value.signal);
    this.writeLength(value.matchers.length, "uint16", "big_endian");
    for (let value_matchers__iter_index = 0; value_matchers__iter_index < value.matchers.length; value_matchers__iter_index++) {
      const value_matchers__iter = value.matchers[value_matchers__iter_index];
      const encoder_value_matchers__iter = new MatcherSpecEncoder();
      this.beginNested(encoder_value_matchers__iter);
      encoder_value_matchers__iter.encodeContent(value_matchers__iter);
      this.endNested(encoder_value_matchers__iter);
    }
    this.writeUint64(value.ts_min_unix_nano, "big_endian");
    this.writeUint64(value.ts_max_unix_nano, "big_endian");
    const value_body_contains_bytes = new globalThis.TextEncoder().encode(value.body_contains);
    this.writeLength(value_body_contains_bytes.length, "uint32", "big_endian");
    for (const byte of value_body_contains_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a LiveQuery value.
   */
  calculateSize(value: LiveQueryInput): number {
    let size = 0;
    size += 2; // tag (const) + signal
    {
      const matchers_encoder = new MatcherSpecEncoder();
      for (const matchers_item of value.matchers) {
        size += matchers_encoder.calculateSize(matchers_item);
      }
    }
    size += 18; // matchers length prefix (uint16) + ts_min_unix_nano + ts_max_unix_nano
    size += new globalThis.TextEncoder().encode(value.body_contains).length;
    size += 4; // body_contains length prefix (uint32)
    return size;
  }
}

export class LiveQueryDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LiveQueryOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 82) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 82, got " + value.tag);
    }
    value.signal = this.readUint8();
    value.matchers = [];
    const matchers_length = this.readUint16("big_endian");
    const matchers_length_checked = this.checkItemCount(matchers_length, 16);
    for (let i = 0; i < matchers_length_checked; i++) {
      let matchers__iter: any;
      matchers__iter = {};
      const matchers__iter_spec_length = this.readUint16("big_endian");
      matchers__iter.spec = this.decodeText(this.readBytesSlice(matchers__iter_spec_length), "utf8", "big_endian");
      value.matchers.push(matchers__iter);
    }
    value.ts_min_unix_nano = this.readUint64("big_endian");
    value.ts_max_unix_nano = this.readUint64("big_endian");
    const body_contains_length = this.readUint32("big_endian");
    value.body_contains = this.decodeText(this.readBytesSlice(body_contains_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * An ingester's reply to a LiveQuery (D-054): its retained recent records matching the request, each tagged with the WAL (shard, segment) the merged query dedups against. `writer_uuid` identifies this ingester's WAL instance (combined with signal + each record's shard). Exactly one LiveBatch is sent per LiveQuery, then the connection closes.
 */
export interface LiveBatchInput {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  writer_uuid: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  records: LiveRecordInput[];
}

/**
 * An ingester's reply to a LiveQuery (D-054): its retained recent records matching the request, each tagged with the WAL (shard, segment) the merged query dedups against. `writer_uuid` identifies this ingester's WAL instance (combined with signal + each record's shard). Exactly one LiveBatch is sent per LiveQuery, then the connection closes.
 */
export interface LiveBatchOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  writer_uuid: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  records: LiveRecordOutput[];
}

export type LiveBatch = LiveBatchOutput;

export class LiveBatchEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LiveBatchInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LiveBatchInput): void {
    this.writeUint8(83);
    // Validate fixed-length array
    if (value.writer_uuid.length !== 16) {
      throw new Error(`Array 'writer_uuid' must have exactly 16 elements, got ${value.writer_uuid.length}`);
    }
    for (let value_writer_uuid__iter_index = 0; value_writer_uuid__iter_index < value.writer_uuid.length; value_writer_uuid__iter_index++) {
      const value_writer_uuid__iter = value.writer_uuid[value_writer_uuid__iter_index];
      this.writeUint8(value_writer_uuid__iter);
    }
    this.writeLength(value.records.length, "uint32", "big_endian");
    for (let value_records__iter_index = 0; value_records__iter_index < value.records.length; value_records__iter_index++) {
      const value_records__iter = value.records[value_records__iter_index];
      const encoder_value_records__iter = new LiveRecordEncoder();
      this.beginNested(encoder_value_records__iter);
      encoder_value_records__iter.encodeContent(value_records__iter);
      this.endNested(encoder_value_records__iter);
    }
  }

  /**
   * Calculate the encoded size of a LiveBatch value.
   */
  calculateSize(value: LiveBatchInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += value.writer_uuid.length;
    {
      const records_encoder = new LiveRecordEncoder();
      for (const records_item of value.records) {
        size += records_encoder.calculateSize(records_item);
      }
    }
    size += 4; // records length prefix (uint32)
    return size;
  }
}

export class LiveBatchDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LiveBatchOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 83) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 83, got " + value.tag);
    }
    value.writer_uuid = [];
    for (let i = 0; i < 16; i++) {
      let writer_uuid__iter: any;
      writer_uuid__iter = this.readUint8();
      value.writer_uuid.push(writer_uuid__iter);
    }
    value.records = [];
    const records_length = this.readUint32("big_endian");
    const records_length_checked = this.checkItemCount(records_length, 232);
    for (let i = 0; i < records_length_checked; i++) {
      let records__iter: any;
      records__iter = {};
      records__iter.wal_shard = this.readUint32("big_endian");
      records__iter.wal_seg = this.readUint64("big_endian");
      records__iter.ts_unix_nano = this.readUint64("big_endian");
      records__iter.severity = this.readUint8();
      records__iter.labels = [];
      const records__iter_labels_length = this.readUint16("big_endian");
      const records__iter_labels_length_checked = this.checkItemCount(records__iter_labels_length, 24);
      for (let i = 0; i < records__iter_labels_length_checked; i++) {
        let records__iter_labels__iter: any;
        records__iter_labels__iter = {};
        const records__iter_labels__iter_key_length = this.readUint8();
        records__iter_labels__iter.key = this.decodeText(this.readBytesSlice(records__iter_labels__iter_key_length), "utf8", "big_endian");
        const records__iter_labels__iter_value_length = this.readUint16("big_endian");
        records__iter_labels__iter.value = this.decodeText(this.readBytesSlice(records__iter_labels__iter_value_length), "utf8", "big_endian");
        records__iter.labels.push(records__iter_labels__iter);
      }
      const records__iter_body_length = this.readUint32("big_endian");
      records__iter.body = this.decodeText(this.readBytesSlice(records__iter_body_length), "utf8", "big_endian");
      records__iter.attributes = [];
      const records__iter_attributes_length = this.readUint16("big_endian");
      const records__iter_attributes_length_checked = this.checkItemCount(records__iter_attributes_length, 24);
      for (let i = 0; i < records__iter_attributes_length_checked; i++) {
        let records__iter_attributes__iter: any;
        records__iter_attributes__iter = {};
        const records__iter_attributes__iter_key_length = this.readUint8();
        records__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(records__iter_attributes__iter_key_length), "utf8", "big_endian");
        const records__iter_attributes__iter_value_length = this.readUint16("big_endian");
        records__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(records__iter_attributes__iter_value_length), "utf8", "big_endian");
        records__iter.attributes.push(records__iter_attributes__iter);
      }
      value.records.push(records__iter);
    }
    return value;
  }
}

/**
 * One retained log record in a LiveBatch. `wal_shard`/`wal_seg` are the dedup tag: the merged query keeps this record iff `wal_seg > H(writer_uuid, signal, wal_shard)`, the catalog's durable per-WAL-instance segment high-water. Everything else mirrors a stored logs row (ts/severity/labels/body/attributes).
 */
export interface LiveRecordInput {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  wal_shard: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  wal_seg: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  severity: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
}

/**
 * One retained log record in a LiveBatch. `wal_shard`/`wal_seg` are the dedup tag: the merged query keeps this record iff `wal_seg > H(writer_uuid, signal, wal_shard)`, the catalog's durable per-WAL-instance segment high-water. Everything else mirrors a stored logs row (ts/severity/labels/body/attributes).
 */
export interface LiveRecordOutput {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  wal_shard: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  wal_seg: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  severity: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
}

export type LiveRecord = LiveRecordOutput;

export class LiveRecordEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LiveRecordInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LiveRecordInput): void {
    this.writeUint32(value.wal_shard, "big_endian");
    this.writeUint64(value.wal_seg, "big_endian");
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint8(value.severity);
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
    const value_body_bytes = new globalThis.TextEncoder().encode(value.body);
    this.writeLength(value_body_bytes.length, "uint32", "big_endian");
    for (const byte of value_body_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
  }

  /**
   * Calculate the encoded size of a LiveRecord value.
   */
  calculateSize(value: LiveRecordInput): number {
    let size = 0;
    size += 21; // wal_shard + wal_seg + ts_unix_nano + severity
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 2; // labels length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.body).length;
    size += 4; // body length prefix (uint32)
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    return size;
  }
}

export class LiveRecordDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LiveRecordOutput {
    const value: any = {};

    value.wal_shard = this.readUint32("big_endian");
    value.wal_seg = this.readUint64("big_endian");
    value.ts_unix_nano = this.readUint64("big_endian");
    value.severity = this.readUint8();
    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    const body_length = this.readUint32("big_endian");
    value.body = this.decodeText(this.readBytesSlice(body_length), "utf8", "big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    return value;
  }
}

/**
 * A key-value label, used by every signal. UTF-8 throughout.
 */
export interface LabelPairInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  key: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  value: string;
}

/**
 * A key-value label, used by every signal. UTF-8 throughout.
 */
export interface LabelPairOutput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  key: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  value: string;
}

export type LabelPair = LabelPairOutput;

export class LabelPairEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LabelPairInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LabelPairInput): void {
    const value_key_bytes = new globalThis.TextEncoder().encode(value.key);
    this.writeLength(value_key_bytes.length, "uint8", "big_endian");
    for (const byte of value_key_bytes) {
      this.writeUint8(byte);
    }
    const value_value_bytes = new globalThis.TextEncoder().encode(value.value);
    this.writeLength(value_value_bytes.length, "uint16", "big_endian");
    for (const byte of value_value_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a LabelPair value.
   */
  calculateSize(value: LabelPairInput): number {
    let size = 0;
    size += new globalThis.TextEncoder().encode(value.key).length;
    size += 1; // key length prefix (uint8)
    size += new globalThis.TextEncoder().encode(value.value).length;
    size += 2; // value length prefix (uint16)
    return size;
  }
}

export class LabelPairDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LabelPairOutput {
    const value: any = {};

    const key_length = this.readUint8();
    value.key = this.decodeText(this.readBytesSlice(key_length), "utf8", "big_endian");
    const value_length = this.readUint16("big_endian");
    value.value = this.decodeText(this.readBytesSlice(value_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Body of a metrics Batch after decompression. Series dictionary plus samples that reference fingerprints.
 */
export interface MetricsBatchInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  series: SeriesDictEntryInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  samples: MetricSampleInput[];
}

/**
 * Body of a metrics Batch after decompression. Series dictionary plus samples that reference fingerprints.
 */
export interface MetricsBatchOutput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  series: SeriesDictEntryOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  samples: MetricSampleOutput[];
}

export type MetricsBatch = MetricsBatchOutput;

export class MetricsBatchEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricsBatchInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricsBatchInput): void {
    this.writeLength(value.series.length, "uint32", "big_endian");
    for (let value_series__iter_index = 0; value_series__iter_index < value.series.length; value_series__iter_index++) {
      const value_series__iter = value.series[value_series__iter_index];
      const encoder_value_series__iter = new SeriesDictEntryEncoder();
      this.beginNested(encoder_value_series__iter);
      encoder_value_series__iter.encodeContent(value_series__iter);
      this.endNested(encoder_value_series__iter);
    }
    this.writeLength(value.samples.length, "uint32", "big_endian");
    for (let value_samples__iter_index = 0; value_samples__iter_index < value.samples.length; value_samples__iter_index++) {
      const value_samples__iter = value.samples[value_samples__iter_index];
      const encoder_value_samples__iter = new MetricSampleEncoder();
      this.beginNested(encoder_value_samples__iter);
      encoder_value_samples__iter.encodeContent(value_samples__iter);
      this.endNested(encoder_value_samples__iter);
    }
  }

  /**
   * Calculate the encoded size of a MetricsBatch value.
   */
  calculateSize(value: MetricsBatchInput): number {
    let size = 0;
    {
      const series_encoder = new SeriesDictEntryEncoder();
      for (const series_item of value.series) {
        size += series_encoder.calculateSize(series_item);
      }
    }
    size += 4; // series length prefix (uint32)
    {
      const samples_encoder = new MetricSampleEncoder();
      for (const samples_item of value.samples) {
        size += samples_encoder.calculateSize(samples_item);
      }
    }
    size += 4; // samples length prefix (uint32)
    return size;
  }
}

export class MetricsBatchDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricsBatchOutput {
    const value: any = {};

    value.series = [];
    const series_length = this.readUint32("big_endian");
    const series_length_checked = this.checkItemCount(series_length, 88);
    for (let i = 0; i < series_length_checked; i++) {
      let series__iter: any;
      series__iter = {};
      series__iter.fingerprint = this.readUint64("big_endian");
      series__iter.metric_type = this.readUint8();
      series__iter.labels = [];
      const series__iter_labels_length = this.readUint16("big_endian");
      const series__iter_labels_length_checked = this.checkItemCount(series__iter_labels_length, 24);
      for (let i = 0; i < series__iter_labels_length_checked; i++) {
        let series__iter_labels__iter: any;
        series__iter_labels__iter = {};
        const series__iter_labels__iter_key_length = this.readUint8();
        series__iter_labels__iter.key = this.decodeText(this.readBytesSlice(series__iter_labels__iter_key_length), "utf8", "big_endian");
        const series__iter_labels__iter_value_length = this.readUint16("big_endian");
        series__iter_labels__iter.value = this.decodeText(this.readBytesSlice(series__iter_labels__iter_value_length), "utf8", "big_endian");
        series__iter.labels.push(series__iter_labels__iter);
      }
      value.series.push(series__iter);
    }
    value.samples = [];
    const samples_length = this.readUint32("big_endian");
    const samples_length_checked = this.checkItemCount(samples_length, 192);
    for (let i = 0; i < samples_length_checked; i++) {
      let samples__iter: any;
      samples__iter = {};
      samples__iter.fingerprint = this.readUint64("big_endian");
      samples__iter.ts_unix_nano = this.readUint64("big_endian");
      samples__iter.value = this.readFloat64("big_endian");
      value.samples.push(samples__iter);
    }
    return value;
  }
}

/**
 * Declares a series (set of labels) and its xxh3-64 fingerprint. The agent computes the fingerprint; the server validates it on receipt.
 */
export interface SeriesDictEntryInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  fingerprint: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  metric_type: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
}

/**
 * Declares a series (set of labels) and its xxh3-64 fingerprint. The agent computes the fingerprint; the server validates it on receipt.
 */
export interface SeriesDictEntryOutput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  fingerprint: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  metric_type: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
}

export type SeriesDictEntry = SeriesDictEntryOutput;

export class SeriesDictEntryEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SeriesDictEntryInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SeriesDictEntryInput): void {
    this.writeUint64(value.fingerprint, "big_endian");
    this.writeUint8(value.metric_type);
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
  }

  /**
   * Calculate the encoded size of a SeriesDictEntry value.
   */
  calculateSize(value: SeriesDictEntryInput): number {
    let size = 0;
    size += 9; // fingerprint + metric_type
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 2; // labels length prefix (uint16)
    return size;
  }
}

export class SeriesDictEntryDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SeriesDictEntryOutput {
    const value: any = {};

    value.fingerprint = this.readUint64("big_endian");
    value.metric_type = this.readUint8();
    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    return value;
  }
}

/**
 * One scalar observation. Histograms and summaries are exploded into multiple samples before serialisation.
 */
export interface MetricSampleInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  fingerprint: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

/**
 * One scalar observation. Histograms and summaries are exploded into multiple samples before serialisation.
 */
export interface MetricSampleOutput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  fingerprint: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

export type MetricSample = MetricSampleOutput;

export class MetricSampleEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricSampleInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricSampleInput): void {
    this.writeUint64(value.fingerprint, "big_endian");
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeFloat64(value.value, "big_endian");
  }

  /**
   * Calculate the encoded size of a MetricSample value.
   */
  calculateSize(_value: MetricSampleInput): number {
    return 24; // fingerprint + ts_unix_nano + value
  }
}

export class MetricSampleDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricSampleOutput {
    const value: any = {};

    value.fingerprint = this.readUint64("big_endian");
    value.ts_unix_nano = this.readUint64("big_endian");
    value.value = this.readFloat64("big_endian");
    return value;
  }
}

/**
 * Body of a logs Batch after decompression. Records are pre-grouped by label set at the agent.
 */
export interface LogsBatchInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  streams: LogStreamInput[];
}

/**
 * Body of a logs Batch after decompression. Records are pre-grouped by label set at the agent.
 */
export interface LogsBatchOutput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  streams: LogStreamOutput[];
}

export type LogsBatch = LogsBatchOutput;

export class LogsBatchEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LogsBatchInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LogsBatchInput): void {
    this.writeLength(value.streams.length, "uint32", "big_endian");
    for (let value_streams__iter_index = 0; value_streams__iter_index < value.streams.length; value_streams__iter_index++) {
      const value_streams__iter = value.streams[value_streams__iter_index];
      const encoder_value_streams__iter = new LogStreamEncoder();
      this.beginNested(encoder_value_streams__iter);
      encoder_value_streams__iter.encodeContent(value_streams__iter);
      this.endNested(encoder_value_streams__iter);
    }
  }

  /**
   * Calculate the encoded size of a LogsBatch value.
   */
  calculateSize(value: LogsBatchInput): number {
    let size = 0;
    {
      const streams_encoder = new LogStreamEncoder();
      for (const streams_item of value.streams) {
        size += streams_encoder.calculateSize(streams_item);
      }
    }
    size += 4; // streams length prefix (uint32)
    return size;
  }
}

export class LogsBatchDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LogsBatchOutput {
    const value: any = {};

    value.streams = [];
    const streams_length = this.readUint32("big_endian");
    const streams_length_checked = this.checkItemCount(streams_length, 112);
    for (let i = 0; i < streams_length_checked; i++) {
      let streams__iter: any;
      streams__iter = {};
      streams__iter.fingerprint = this.readUint64("big_endian");
      streams__iter.labels = [];
      const streams__iter_labels_length = this.readUint16("big_endian");
      const streams__iter_labels_length_checked = this.checkItemCount(streams__iter_labels_length, 24);
      for (let i = 0; i < streams__iter_labels_length_checked; i++) {
        let streams__iter_labels__iter: any;
        streams__iter_labels__iter = {};
        const streams__iter_labels__iter_key_length = this.readUint8();
        streams__iter_labels__iter.key = this.decodeText(this.readBytesSlice(streams__iter_labels__iter_key_length), "utf8", "big_endian");
        const streams__iter_labels__iter_value_length = this.readUint16("big_endian");
        streams__iter_labels__iter.value = this.decodeText(this.readBytesSlice(streams__iter_labels__iter_value_length), "utf8", "big_endian");
        streams__iter.labels.push(streams__iter_labels__iter);
      }
      streams__iter.entries = [];
      const streams__iter_entries_length = this.readUint32("big_endian");
      const streams__iter_entries_length_checked = this.checkItemCount(streams__iter_entries_length, 120);
      for (let i = 0; i < streams__iter_entries_length_checked; i++) {
        let streams__iter_entries__iter: any;
        streams__iter_entries__iter = {};
        streams__iter_entries__iter.ts_unix_nano = this.readUint64("big_endian");
        streams__iter_entries__iter.severity = this.readUint8();
        const streams__iter_entries__iter_body_length = this.readUint32("big_endian");
        streams__iter_entries__iter.body = this.decodeText(this.readBytesSlice(streams__iter_entries__iter_body_length), "utf8", "big_endian");
        streams__iter_entries__iter.attributes = [];
        const streams__iter_entries__iter_attributes_length = this.readUint16("big_endian");
        const streams__iter_entries__iter_attributes_length_checked = this.checkItemCount(streams__iter_entries__iter_attributes_length, 24);
        for (let i = 0; i < streams__iter_entries__iter_attributes_length_checked; i++) {
          let streams__iter_entries__iter_attributes__iter: any;
          streams__iter_entries__iter_attributes__iter = {};
          const streams__iter_entries__iter_attributes__iter_key_length = this.readUint8();
          streams__iter_entries__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(streams__iter_entries__iter_attributes__iter_key_length), "utf8", "big_endian");
          const streams__iter_entries__iter_attributes__iter_value_length = this.readUint16("big_endian");
          streams__iter_entries__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(streams__iter_entries__iter_attributes__iter_value_length), "utf8", "big_endian");
          streams__iter_entries__iter.attributes.push(streams__iter_entries__iter_attributes__iter);
        }
        streams__iter.entries.push(streams__iter_entries__iter);
      }
      value.streams.push(streams__iter);
    }
    return value;
  }
}

/**
 * Capability-gated logs-v2 envelope. Each record is an opaque, length-delimited canonical raw log record validated by the hand-written bounded streaming parser; keeping recursion outside binschema prevents generated recursive allocations.
 */
export interface LogsBatchV2Input {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  records: OpaqueLogRecordV2Input[];
}

/**
 * Capability-gated logs-v2 envelope. Each record is an opaque, length-delimited canonical raw log record validated by the hand-written bounded streaming parser; keeping recursion outside binschema prevents generated recursive allocations.
 */
export interface LogsBatchV2Output {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  magic: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  raw_version: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  records: OpaqueLogRecordV2Output[];
}

export type LogsBatchV2 = LogsBatchV2Output;

export class LogsBatchV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LogsBatchV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LogsBatchV2Input): void {
    this.writeUint32(1397502464, "big_endian");
    this.writeUint16(1, "big_endian");
    this.writeLength(value.records.length, "uint32", "big_endian");
    for (let value_records__iter_index = 0; value_records__iter_index < value.records.length; value_records__iter_index++) {
      const value_records__iter = value.records[value_records__iter_index];
      const encoder_value_records__iter = new OpaqueLogRecordV2Encoder();
      this.beginNested(encoder_value_records__iter);
      encoder_value_records__iter.encodeContent(value_records__iter);
      this.endNested(encoder_value_records__iter);
    }
  }

  /**
   * Calculate the encoded size of a LogsBatchV2 value.
   */
  calculateSize(value: LogsBatchV2Input): number {
    let size = 0;
    size += 6; // magic (const) + raw_version (const)
    {
      const records_encoder = new OpaqueLogRecordV2Encoder();
      for (const records_item of value.records) {
        size += records_encoder.calculateSize(records_item);
      }
    }
    size += 4; // records length prefix (uint32)
    return size;
  }
}

export class LogsBatchV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LogsBatchV2Output {
    const value: any = {};

    value.magic = this.readUint32("big_endian");
    if (value.magic !== 1397502464) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'magic': expected the constant 1397502464, got " + value.magic);
    }
    value.raw_version = this.readUint16("big_endian");
    if (value.raw_version !== 1) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'raw_version': expected the constant 1, got " + value.raw_version);
    }
    value.records = [];
    const records_length = this.readUint32("big_endian");
    const records_length_checked = this.checkItemCount(records_length, 32);
    for (let i = 0; i < records_length_checked; i++) {
      let records__iter: any;
      records__iter = {};
      records__iter.value = [];
      const records__iter_value_length = this.readUint32("big_endian");
      const records__iter_value_length_checked = this.checkItemCount(records__iter_value_length, 8);
      for (let i = 0; i < records__iter_value_length_checked; i++) {
        let records__iter_value__iter: any;
        records__iter_value__iter = this.readUint8();
        records__iter.value.push(records__iter_value__iter);
      }
      value.records.push(records__iter);
    }
    return value;
  }
}

/**
 * One length-delimited canonical raw log record. Its recursive typed-value grammar is validated and borrowed by streaming_logs_v2.
 */
export interface OpaqueLogRecordV2Input {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  value: number[];
}

/**
 * One length-delimited canonical raw log record. Its recursive typed-value grammar is validated and borrowed by streaming_logs_v2.
 */
export interface OpaqueLogRecordV2Output {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  value: number[];
}

export type OpaqueLogRecordV2 = OpaqueLogRecordV2Output;

export class OpaqueLogRecordV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: OpaqueLogRecordV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: OpaqueLogRecordV2Input): void {
    this.writeLength(value.value.length, "uint32", "big_endian");
    for (let value_value__iter_index = 0; value_value__iter_index < value.value.length; value_value__iter_index++) {
      const value_value__iter = value.value[value_value__iter_index];
      this.writeUint8(value_value__iter);
    }
  }

  /**
   * Calculate the encoded size of a OpaqueLogRecordV2 value.
   */
  calculateSize(value: OpaqueLogRecordV2Input): number {
    let size = 0;
    size += value.value.length;
    size += 4; // value length prefix (uint32)
    return size;
  }
}

export class OpaqueLogRecordV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): OpaqueLogRecordV2Output {
    const value: any = {};

    value.value = [];
    const value_length = this.readUint32("big_endian");
    const value_length_checked = this.checkItemCount(value_length, 8);
    for (let i = 0; i < value_length_checked; i++) {
      let value__iter: any;
      value__iter = this.readUint8();
      value.value.push(value__iter);
    }
    return value;
  }
}

/**
 * A run of log entries sharing the same labels. Fingerprint follows the same xxh3-64 convention as metrics.
 */
export interface LogStreamInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  fingerprint: bigint;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  entries: LogEntryInput[];
}

/**
 * A run of log entries sharing the same labels. Fingerprint follows the same xxh3-64 convention as metrics.
 */
export interface LogStreamOutput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  fingerprint: bigint;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  entries: LogEntryOutput[];
}

export type LogStream = LogStreamOutput;

export class LogStreamEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LogStreamInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LogStreamInput): void {
    this.writeUint64(value.fingerprint, "big_endian");
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
    this.writeLength(value.entries.length, "uint32", "big_endian");
    for (let value_entries__iter_index = 0; value_entries__iter_index < value.entries.length; value_entries__iter_index++) {
      const value_entries__iter = value.entries[value_entries__iter_index];
      const encoder_value_entries__iter = new LogEntryEncoder();
      this.beginNested(encoder_value_entries__iter);
      encoder_value_entries__iter.encodeContent(value_entries__iter);
      this.endNested(encoder_value_entries__iter);
    }
  }

  /**
   * Calculate the encoded size of a LogStream value.
   */
  calculateSize(value: LogStreamInput): number {
    let size = 0;
    size += 8; // fingerprint
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 2; // labels length prefix (uint16)
    {
      const entries_encoder = new LogEntryEncoder();
      for (const entries_item of value.entries) {
        size += entries_encoder.calculateSize(entries_item);
      }
    }
    size += 4; // entries length prefix (uint32)
    return size;
  }
}

export class LogStreamDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LogStreamOutput {
    const value: any = {};

    value.fingerprint = this.readUint64("big_endian");
    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    value.entries = [];
    const entries_length = this.readUint32("big_endian");
    const entries_length_checked = this.checkItemCount(entries_length, 120);
    for (let i = 0; i < entries_length_checked; i++) {
      let entries__iter: any;
      entries__iter = {};
      entries__iter.ts_unix_nano = this.readUint64("big_endian");
      entries__iter.severity = this.readUint8();
      const entries__iter_body_length = this.readUint32("big_endian");
      entries__iter.body = this.decodeText(this.readBytesSlice(entries__iter_body_length), "utf8", "big_endian");
      entries__iter.attributes = [];
      const entries__iter_attributes_length = this.readUint16("big_endian");
      const entries__iter_attributes_length_checked = this.checkItemCount(entries__iter_attributes_length, 24);
      for (let i = 0; i < entries__iter_attributes_length_checked; i++) {
        let entries__iter_attributes__iter: any;
        entries__iter_attributes__iter = {};
        const entries__iter_attributes__iter_key_length = this.readUint8();
        entries__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(entries__iter_attributes__iter_key_length), "utf8", "big_endian");
        const entries__iter_attributes__iter_value_length = this.readUint16("big_endian");
        entries__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(entries__iter_attributes__iter_value_length), "utf8", "big_endian");
        entries__iter.attributes.push(entries__iter_attributes__iter);
      }
      value.entries.push(entries__iter);
    }
    return value;
  }
}

/**
 * One log line plus per-entry attributes that aren't part of the stream's stable label set.
 */
export interface LogEntryInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  severity: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
}

/**
 * One log line plus per-entry attributes that aren't part of the stream's stable label set.
 */
export interface LogEntryOutput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  severity: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
}

export type LogEntry = LogEntryOutput;

export class LogEntryEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LogEntryInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LogEntryInput): void {
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint8(value.severity);
    const value_body_bytes = new globalThis.TextEncoder().encode(value.body);
    this.writeLength(value_body_bytes.length, "uint32", "big_endian");
    for (const byte of value_body_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
  }

  /**
   * Calculate the encoded size of a LogEntry value.
   */
  calculateSize(value: LogEntryInput): number {
    let size = 0;
    size += 9; // ts_unix_nano + severity
    size += new globalThis.TextEncoder().encode(value.body).length;
    size += 4; // body length prefix (uint32)
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    return size;
  }
}

export class LogEntryDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LogEntryOutput {
    const value: any = {};

    value.ts_unix_nano = this.readUint64("big_endian");
    value.severity = this.readUint8();
    const body_length = this.readUint32("big_endian");
    value.body = this.decodeText(this.readBytesSlice(body_length), "utf8", "big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    return value;
  }
}

/**
 * Body of a traces Batch after decompression. OTel-aligned with per-batch resource/scope dictionaries.
 */
export interface TracesBatchInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  resources: ResourceEntryInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  scopes: ScopeEntryInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  spans: SpanInput[];
}

/**
 * Body of a traces Batch after decompression. OTel-aligned with per-batch resource/scope dictionaries.
 */
export interface TracesBatchOutput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  resources: ResourceEntryOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  scopes: ScopeEntryOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  spans: SpanOutput[];
}

export type TracesBatch = TracesBatchOutput;

export class TracesBatchEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: TracesBatchInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: TracesBatchInput): void {
    this.writeLength(value.resources.length, "uint16", "big_endian");
    for (let value_resources__iter_index = 0; value_resources__iter_index < value.resources.length; value_resources__iter_index++) {
      const value_resources__iter = value.resources[value_resources__iter_index];
      const encoder_value_resources__iter = new ResourceEntryEncoder();
      this.beginNested(encoder_value_resources__iter);
      encoder_value_resources__iter.encodeContent(value_resources__iter);
      this.endNested(encoder_value_resources__iter);
    }
    this.writeLength(value.scopes.length, "uint16", "big_endian");
    for (let value_scopes__iter_index = 0; value_scopes__iter_index < value.scopes.length; value_scopes__iter_index++) {
      const value_scopes__iter = value.scopes[value_scopes__iter_index];
      const encoder_value_scopes__iter = new ScopeEntryEncoder();
      this.beginNested(encoder_value_scopes__iter);
      encoder_value_scopes__iter.encodeContent(value_scopes__iter);
      this.endNested(encoder_value_scopes__iter);
    }
    this.writeLength(value.spans.length, "uint32", "big_endian");
    for (let value_spans__iter_index = 0; value_spans__iter_index < value.spans.length; value_spans__iter_index++) {
      const value_spans__iter = value.spans[value_spans__iter_index];
      const encoder_value_spans__iter = new SpanEncoder();
      this.beginNested(encoder_value_spans__iter);
      encoder_value_spans__iter.encodeContent(value_spans__iter);
      this.endNested(encoder_value_spans__iter);
    }
  }

  /**
   * Calculate the encoded size of a TracesBatch value.
   */
  calculateSize(value: TracesBatchInput): number {
    let size = 0;
    {
      const resources_encoder = new ResourceEntryEncoder();
      for (const resources_item of value.resources) {
        size += resources_encoder.calculateSize(resources_item);
      }
    }
    size += 2; // resources length prefix (uint16)
    {
      const scopes_encoder = new ScopeEntryEncoder();
      for (const scopes_item of value.scopes) {
        size += scopes_encoder.calculateSize(scopes_item);
      }
    }
    size += 2; // scopes length prefix (uint16)
    {
      const spans_encoder = new SpanEncoder();
      for (const spans_item of value.spans) {
        size += spans_encoder.calculateSize(spans_item);
      }
    }
    size += 4; // spans length prefix (uint32)
    return size;
  }
}

export class TracesBatchDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): TracesBatchOutput {
    const value: any = {};

    value.resources = [];
    const resources_length = this.readUint16("big_endian");
    const resources_length_checked = this.checkItemCount(resources_length, 16);
    for (let i = 0; i < resources_length_checked; i++) {
      let resources__iter: any;
      resources__iter = {};
      resources__iter.labels = [];
      const resources__iter_labels_length = this.readUint16("big_endian");
      const resources__iter_labels_length_checked = this.checkItemCount(resources__iter_labels_length, 24);
      for (let i = 0; i < resources__iter_labels_length_checked; i++) {
        let resources__iter_labels__iter: any;
        resources__iter_labels__iter = {};
        const resources__iter_labels__iter_key_length = this.readUint8();
        resources__iter_labels__iter.key = this.decodeText(this.readBytesSlice(resources__iter_labels__iter_key_length), "utf8", "big_endian");
        const resources__iter_labels__iter_value_length = this.readUint16("big_endian");
        resources__iter_labels__iter.value = this.decodeText(this.readBytesSlice(resources__iter_labels__iter_value_length), "utf8", "big_endian");
        resources__iter.labels.push(resources__iter_labels__iter);
      }
      value.resources.push(resources__iter);
    }
    value.scopes = [];
    const scopes_length = this.readUint16("big_endian");
    const scopes_length_checked = this.checkItemCount(scopes_length, 16);
    for (let i = 0; i < scopes_length_checked; i++) {
      let scopes__iter: any;
      scopes__iter = {};
      const scopes__iter_name_length = this.readUint8();
      scopes__iter.name = this.decodeText(this.readBytesSlice(scopes__iter_name_length), "utf8", "big_endian");
      const scopes__iter_version_length = this.readUint8();
      scopes__iter.version = this.decodeText(this.readBytesSlice(scopes__iter_version_length), "ascii", "big_endian");
      value.scopes.push(scopes__iter);
    }
    value.spans = [];
    const spans_length = this.readUint32("big_endian");
    const spans_length_checked = this.checkItemCount(spans_length, 448);
    for (let i = 0; i < spans_length_checked; i++) {
      let spans__iter: any;
      spans__iter = {};
      spans__iter.resource_idx = this.readUint16("big_endian");
      spans__iter.scope_idx = this.readUint16("big_endian");
      spans__iter.trace_id = [];
      for (let i = 0; i < 16; i++) {
        let spans__iter_trace_id__iter: any;
        spans__iter_trace_id__iter = this.readUint8();
        spans__iter.trace_id.push(spans__iter_trace_id__iter);
      }
      spans__iter.span_id = [];
      for (let i = 0; i < 8; i++) {
        let spans__iter_span_id__iter: any;
        spans__iter_span_id__iter = this.readUint8();
        spans__iter.span_id.push(spans__iter_span_id__iter);
      }
      const spans__iter_parent_span_id_present = this.readUint8();
      if (spans__iter_parent_span_id_present !== 0) {
        spans__iter.parent_span_id = [];
        for (let i = 0; i < 8; i++) {
          let spans__iter_parent_span_id__iter: any;
          spans__iter_parent_span_id__iter = this.readUint8();
          spans__iter.parent_span_id.push(spans__iter_parent_span_id__iter);
        }
      }
      const spans__iter_name_length = this.readUint16("big_endian");
      spans__iter.name = this.decodeText(this.readBytesSlice(spans__iter_name_length), "utf8", "big_endian");
      spans__iter.kind = this.readUint8();
      spans__iter.start_unix_nano = this.readUint64("big_endian");
      spans__iter.end_unix_nano = this.readUint64("big_endian");
      spans__iter.status_code = this.readUint8();
      const spans__iter_status_message_length = this.readUint16("big_endian");
      spans__iter.status_message = this.decodeText(this.readBytesSlice(spans__iter_status_message_length), "utf8", "big_endian");
      spans__iter.attributes = [];
      const spans__iter_attributes_length = this.readUint16("big_endian");
      const spans__iter_attributes_length_checked = this.checkItemCount(spans__iter_attributes_length, 24);
      for (let i = 0; i < spans__iter_attributes_length_checked; i++) {
        let spans__iter_attributes__iter: any;
        spans__iter_attributes__iter = {};
        const spans__iter_attributes__iter_key_length = this.readUint8();
        spans__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(spans__iter_attributes__iter_key_length), "utf8", "big_endian");
        const spans__iter_attributes__iter_value_length = this.readUint16("big_endian");
        spans__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(spans__iter_attributes__iter_value_length), "utf8", "big_endian");
        spans__iter.attributes.push(spans__iter_attributes__iter);
      }
      spans__iter.events = [];
      const spans__iter_events_length = this.readUint16("big_endian");
      const spans__iter_events_length_checked = this.checkItemCount(spans__iter_events_length, 88);
      for (let i = 0; i < spans__iter_events_length_checked; i++) {
        let spans__iter_events__iter: any;
        spans__iter_events__iter = {};
        spans__iter_events__iter.ts_unix_nano = this.readUint64("big_endian");
        const spans__iter_events__iter_name_length = this.readUint16("big_endian");
        spans__iter_events__iter.name = this.decodeText(this.readBytesSlice(spans__iter_events__iter_name_length), "utf8", "big_endian");
        spans__iter_events__iter.attributes = [];
        const spans__iter_events__iter_attributes_length = this.readUint8();
        const spans__iter_events__iter_attributes_length_checked = this.checkItemCount(spans__iter_events__iter_attributes_length, 24);
        for (let i = 0; i < spans__iter_events__iter_attributes_length_checked; i++) {
          let spans__iter_events__iter_attributes__iter: any;
          spans__iter_events__iter_attributes__iter = {};
          const spans__iter_events__iter_attributes__iter_key_length = this.readUint8();
          spans__iter_events__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(spans__iter_events__iter_attributes__iter_key_length), "utf8", "big_endian");
          const spans__iter_events__iter_attributes__iter_value_length = this.readUint16("big_endian");
          spans__iter_events__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(spans__iter_events__iter_attributes__iter_value_length), "utf8", "big_endian");
          spans__iter_events__iter.attributes.push(spans__iter_events__iter_attributes__iter);
        }
        spans__iter.events.push(spans__iter_events__iter);
      }
      spans__iter.links = [];
      const spans__iter_links_length = this.readUint8();
      const spans__iter_links_length_checked = this.checkItemCount(spans__iter_links_length, 200);
      for (let i = 0; i < spans__iter_links_length_checked; i++) {
        let spans__iter_links__iter: any;
        spans__iter_links__iter = {};
        spans__iter_links__iter.trace_id = [];
        for (let i = 0; i < 16; i++) {
          let spans__iter_links__iter_trace_id__iter: any;
          spans__iter_links__iter_trace_id__iter = this.readUint8();
          spans__iter_links__iter.trace_id.push(spans__iter_links__iter_trace_id__iter);
        }
        spans__iter_links__iter.span_id = [];
        for (let i = 0; i < 8; i++) {
          let spans__iter_links__iter_span_id__iter: any;
          spans__iter_links__iter_span_id__iter = this.readUint8();
          spans__iter_links__iter.span_id.push(spans__iter_links__iter_span_id__iter);
        }
        spans__iter_links__iter.attributes = [];
        const spans__iter_links__iter_attributes_length = this.readUint8();
        const spans__iter_links__iter_attributes_length_checked = this.checkItemCount(spans__iter_links__iter_attributes_length, 24);
        for (let i = 0; i < spans__iter_links__iter_attributes_length_checked; i++) {
          let spans__iter_links__iter_attributes__iter: any;
          spans__iter_links__iter_attributes__iter = {};
          const spans__iter_links__iter_attributes__iter_key_length = this.readUint8();
          spans__iter_links__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(spans__iter_links__iter_attributes__iter_key_length), "utf8", "big_endian");
          const spans__iter_links__iter_attributes__iter_value_length = this.readUint16("big_endian");
          spans__iter_links__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(spans__iter_links__iter_attributes__iter_value_length), "utf8", "big_endian");
          spans__iter_links__iter.attributes.push(spans__iter_links__iter_attributes__iter);
        }
        spans__iter.links.push(spans__iter_links__iter);
      }
      value.spans.push(spans__iter);
    }
    return value;
  }
}

export interface ResourceEntryInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
}

export interface ResourceEntryOutput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
}

export type ResourceEntry = ResourceEntryOutput;

export class ResourceEntryEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: ResourceEntryInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: ResourceEntryInput): void {
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
  }

  /**
   * Calculate the encoded size of a ResourceEntry value.
   */
  calculateSize(value: ResourceEntryInput): number {
    let size = 0;
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 2; // labels length prefix (uint16)
    return size;
  }
}

export class ResourceEntryDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): ResourceEntryOutput {
    const value: any = {};

    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    return value;
  }
}

export interface ScopeEntryInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  name: string;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint8
   */
  version: string;
}

export interface ScopeEntryOutput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  name: string;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint8
   */
  version: string;
}

export type ScopeEntry = ScopeEntryOutput;

export class ScopeEntryEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: ScopeEntryInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: ScopeEntryInput): void {
    const value_name_bytes = new globalThis.TextEncoder().encode(value.name);
    this.writeLength(value_name_bytes.length, "uint8", "big_endian");
    for (const byte of value_name_bytes) {
      this.writeUint8(byte);
    }
    const value_version_bytes = Array.from(value.version, c => c.charCodeAt(0));
    this.writeLength(value_version_bytes.length, "uint8", "big_endian");
    for (const byte of value_version_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a ScopeEntry value.
   */
  calculateSize(value: ScopeEntryInput): number {
    let size = 0;
    size += new globalThis.TextEncoder().encode(value.name).length;
    size += 1; // name length prefix (uint8)
    size += value.version.length;
    size += 1; // version length prefix (uint8)
    return size;
  }
}

export class ScopeEntryDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): ScopeEntryOutput {
    const value: any = {};

    const name_length = this.readUint8();
    value.name = this.decodeText(this.readBytesSlice(name_length), "utf8", "big_endian");
    const version_length = this.readUint8();
    value.version = this.decodeText(this.readBytesSlice(version_length), "ascii", "big_endian");
    return value;
  }
}

/**
 * One span. References resource and scope dictionaries by index.
 */
export interface SpanInput {
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  resource_idx: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  scope_idx: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  span_id: number[];
  /**
   * Optional
   * Field that may or may not be present. Uses a presence indicator (byte or bit) followed by the value if present.
   */
  parent_span_id: number[] | undefined;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  name: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  kind: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  end_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  status_code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  status_message: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  events: SpanEventInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint8
   */
  links: SpanLinkInput[];
}

/**
 * One span. References resource and scope dictionaries by index.
 */
export interface SpanOutput {
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  resource_idx: number;
  /**
   * 16-bit Unsigned Integer
   * Fixed-width 16-bit unsigned integer (0-65535). Respects endianness configuration (big-endian or little-endian).
   */
  scope_idx: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  span_id: number[];
  /**
   * Optional
   * Field that may or may not be present. Uses a presence indicator (byte or bit) followed by the value if present.
   */
  parent_span_id: number[] | undefined;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  name: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  kind: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  end_unix_nano: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  status_code: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  status_message: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  events: SpanEventOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint8
   */
  links: SpanLinkOutput[];
}

export type Span = SpanOutput;

export class SpanEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SpanInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SpanInput): void {
    this.writeUint16(value.resource_idx, "big_endian");
    this.writeUint16(value.scope_idx, "big_endian");
    // Validate fixed-length array
    if (value.trace_id.length !== 16) {
      throw new Error(`Array 'trace_id' must have exactly 16 elements, got ${value.trace_id.length}`);
    }
    for (let value_trace_id__iter_index = 0; value_trace_id__iter_index < value.trace_id.length; value_trace_id__iter_index++) {
      const value_trace_id__iter = value.trace_id[value_trace_id__iter_index];
      this.writeUint8(value_trace_id__iter);
    }
    // Validate fixed-length array
    if (value.span_id.length !== 8) {
      throw new Error(`Array 'span_id' must have exactly 8 elements, got ${value.span_id.length}`);
    }
    for (let value_span_id__iter_index = 0; value_span_id__iter_index < value.span_id.length; value_span_id__iter_index++) {
      const value_span_id__iter = value.span_id[value_span_id__iter_index];
      this.writeUint8(value_span_id__iter);
    }
    if (value.parent_span_id === undefined || value.parent_span_id === null) {
      this.writeUint8(0);
    } else {
      this.writeUint8(1);
      // Validate fixed-length array
      if (value.parent_span_id.length !== 8) {
        throw new Error(`Array 'parent_span_id' must have exactly 8 elements, got ${value.parent_span_id.length}`);
      }
      for (let value_parent_span_id__iter_index = 0; value_parent_span_id__iter_index < value.parent_span_id.length; value_parent_span_id__iter_index++) {
        const value_parent_span_id__iter = value.parent_span_id[value_parent_span_id__iter_index];
        this.writeUint8(value_parent_span_id__iter);
      }
    }
    const value_name_bytes = new globalThis.TextEncoder().encode(value.name);
    this.writeLength(value_name_bytes.length, "uint16", "big_endian");
    for (const byte of value_name_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint8(value.kind);
    this.writeUint64(value.start_unix_nano, "big_endian");
    this.writeUint64(value.end_unix_nano, "big_endian");
    this.writeUint8(value.status_code);
    const value_status_message_bytes = new globalThis.TextEncoder().encode(value.status_message);
    this.writeLength(value_status_message_bytes.length, "uint16", "big_endian");
    for (const byte of value_status_message_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
    this.writeLength(value.events.length, "uint16", "big_endian");
    for (let value_events__iter_index = 0; value_events__iter_index < value.events.length; value_events__iter_index++) {
      const value_events__iter = value.events[value_events__iter_index];
      const encoder_value_events__iter = new SpanEventEncoder();
      this.beginNested(encoder_value_events__iter);
      encoder_value_events__iter.encodeContent(value_events__iter);
      this.endNested(encoder_value_events__iter);
    }
    this.writeLength(value.links.length, "uint8", "big_endian");
    for (let value_links__iter_index = 0; value_links__iter_index < value.links.length; value_links__iter_index++) {
      const value_links__iter = value.links[value_links__iter_index];
      const encoder_value_links__iter = new SpanLinkEncoder();
      this.beginNested(encoder_value_links__iter);
      encoder_value_links__iter.encodeContent(value_links__iter);
      this.endNested(encoder_value_links__iter);
    }
  }

  /**
   * Calculate the encoded size of a Span value.
   */
  calculateSize(value: SpanInput): number {
    let size = 0;
    size += 4; // resource_idx + scope_idx
    size += value.trace_id.length;
    size += value.span_id.length;
    size += 1; // parent_span_id presence indicator
    if (value.parent_span_id !== undefined && value.parent_span_id !== null) {
      size += value.parent_span_id.length;
    }
    size += new globalThis.TextEncoder().encode(value.name).length;
    size += 20; // name length prefix (uint16) + kind + start_unix_nano + end_unix_nano + status_code
    size += new globalThis.TextEncoder().encode(value.status_message).length;
    size += 2; // status_message length prefix (uint16)
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    {
      const events_encoder = new SpanEventEncoder();
      for (const events_item of value.events) {
        size += events_encoder.calculateSize(events_item);
      }
    }
    size += 2; // events length prefix (uint16)
    {
      const links_encoder = new SpanLinkEncoder();
      for (const links_item of value.links) {
        size += links_encoder.calculateSize(links_item);
      }
    }
    size += 1; // links length prefix (uint8)
    return size;
  }
}

export class SpanDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SpanOutput {
    const value: any = {};

    value.resource_idx = this.readUint16("big_endian");
    value.scope_idx = this.readUint16("big_endian");
    value.trace_id = [];
    for (let i = 0; i < 16; i++) {
      let trace_id__iter: any;
      trace_id__iter = this.readUint8();
      value.trace_id.push(trace_id__iter);
    }
    value.span_id = [];
    for (let i = 0; i < 8; i++) {
      let span_id__iter: any;
      span_id__iter = this.readUint8();
      value.span_id.push(span_id__iter);
    }
    const parent_span_id_present = this.readUint8();
    if (parent_span_id_present !== 0) {
      value.parent_span_id = [];
      for (let i = 0; i < 8; i++) {
        let parent_span_id__iter: any;
        parent_span_id__iter = this.readUint8();
        value.parent_span_id.push(parent_span_id__iter);
      }
    }
    const name_length = this.readUint16("big_endian");
    value.name = this.decodeText(this.readBytesSlice(name_length), "utf8", "big_endian");
    value.kind = this.readUint8();
    value.start_unix_nano = this.readUint64("big_endian");
    value.end_unix_nano = this.readUint64("big_endian");
    value.status_code = this.readUint8();
    const status_message_length = this.readUint16("big_endian");
    value.status_message = this.decodeText(this.readBytesSlice(status_message_length), "utf8", "big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    value.events = [];
    const events_length = this.readUint16("big_endian");
    const events_length_checked = this.checkItemCount(events_length, 88);
    for (let i = 0; i < events_length_checked; i++) {
      let events__iter: any;
      events__iter = {};
      events__iter.ts_unix_nano = this.readUint64("big_endian");
      const events__iter_name_length = this.readUint16("big_endian");
      events__iter.name = this.decodeText(this.readBytesSlice(events__iter_name_length), "utf8", "big_endian");
      events__iter.attributes = [];
      const events__iter_attributes_length = this.readUint8();
      const events__iter_attributes_length_checked = this.checkItemCount(events__iter_attributes_length, 24);
      for (let i = 0; i < events__iter_attributes_length_checked; i++) {
        let events__iter_attributes__iter: any;
        events__iter_attributes__iter = {};
        const events__iter_attributes__iter_key_length = this.readUint8();
        events__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(events__iter_attributes__iter_key_length), "utf8", "big_endian");
        const events__iter_attributes__iter_value_length = this.readUint16("big_endian");
        events__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(events__iter_attributes__iter_value_length), "utf8", "big_endian");
        events__iter.attributes.push(events__iter_attributes__iter);
      }
      value.events.push(events__iter);
    }
    value.links = [];
    const links_length = this.readUint8();
    const links_length_checked = this.checkItemCount(links_length, 200);
    for (let i = 0; i < links_length_checked; i++) {
      let links__iter: any;
      links__iter = {};
      links__iter.trace_id = [];
      for (let i = 0; i < 16; i++) {
        let links__iter_trace_id__iter: any;
        links__iter_trace_id__iter = this.readUint8();
        links__iter.trace_id.push(links__iter_trace_id__iter);
      }
      links__iter.span_id = [];
      for (let i = 0; i < 8; i++) {
        let links__iter_span_id__iter: any;
        links__iter_span_id__iter = this.readUint8();
        links__iter.span_id.push(links__iter_span_id__iter);
      }
      links__iter.attributes = [];
      const links__iter_attributes_length = this.readUint8();
      const links__iter_attributes_length_checked = this.checkItemCount(links__iter_attributes_length, 24);
      for (let i = 0; i < links__iter_attributes_length_checked; i++) {
        let links__iter_attributes__iter: any;
        links__iter_attributes__iter = {};
        const links__iter_attributes__iter_key_length = this.readUint8();
        links__iter_attributes__iter.key = this.decodeText(this.readBytesSlice(links__iter_attributes__iter_key_length), "utf8", "big_endian");
        const links__iter_attributes__iter_value_length = this.readUint16("big_endian");
        links__iter_attributes__iter.value = this.decodeText(this.readBytesSlice(links__iter_attributes__iter_value_length), "utf8", "big_endian");
        links__iter.attributes.push(links__iter_attributes__iter);
      }
      value.links.push(links__iter);
    }
    return value;
  }
}

export interface SpanEventInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  name: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint8
   */
  attributes: LabelPairInput[];
}

export interface SpanEventOutput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  name: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint8
   */
  attributes: LabelPairOutput[];
}

export type SpanEvent = SpanEventOutput;

export class SpanEventEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SpanEventInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SpanEventInput): void {
    this.writeUint64(value.ts_unix_nano, "big_endian");
    const value_name_bytes = new globalThis.TextEncoder().encode(value.name);
    this.writeLength(value_name_bytes.length, "uint16", "big_endian");
    for (const byte of value_name_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.attributes.length, "uint8", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
  }

  /**
   * Calculate the encoded size of a SpanEvent value.
   */
  calculateSize(value: SpanEventInput): number {
    let size = 0;
    size += 8; // ts_unix_nano
    size += new globalThis.TextEncoder().encode(value.name).length;
    size += 2; // name length prefix (uint16)
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 1; // attributes length prefix (uint8)
    return size;
  }
}

export class SpanEventDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SpanEventOutput {
    const value: any = {};

    value.ts_unix_nano = this.readUint64("big_endian");
    const name_length = this.readUint16("big_endian");
    value.name = this.decodeText(this.readBytesSlice(name_length), "utf8", "big_endian");
    value.attributes = [];
    const attributes_length = this.readUint8();
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    return value;
  }
}

export interface SpanLinkInput {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  span_id: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint8
   */
  attributes: LabelPairInput[];
}

export interface SpanLinkOutput {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  span_id: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint8
   */
  attributes: LabelPairOutput[];
}

export type SpanLink = SpanLinkOutput;

export class SpanLinkEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SpanLinkInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SpanLinkInput): void {
    // Validate fixed-length array
    if (value.trace_id.length !== 16) {
      throw new Error(`Array 'trace_id' must have exactly 16 elements, got ${value.trace_id.length}`);
    }
    for (let value_trace_id__iter_index = 0; value_trace_id__iter_index < value.trace_id.length; value_trace_id__iter_index++) {
      const value_trace_id__iter = value.trace_id[value_trace_id__iter_index];
      this.writeUint8(value_trace_id__iter);
    }
    // Validate fixed-length array
    if (value.span_id.length !== 8) {
      throw new Error(`Array 'span_id' must have exactly 8 elements, got ${value.span_id.length}`);
    }
    for (let value_span_id__iter_index = 0; value_span_id__iter_index < value.span_id.length; value_span_id__iter_index++) {
      const value_span_id__iter = value.span_id[value_span_id__iter_index];
      this.writeUint8(value_span_id__iter);
    }
    this.writeLength(value.attributes.length, "uint8", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
  }

  /**
   * Calculate the encoded size of a SpanLink value.
   */
  calculateSize(value: SpanLinkInput): number {
    let size = 0;
    size += value.trace_id.length;
    size += value.span_id.length;
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 1; // attributes length prefix (uint8)
    return size;
  }
}

export class SpanLinkDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SpanLinkOutput {
    const value: any = {};

    value.trace_id = [];
    for (let i = 0; i < 16; i++) {
      let trace_id__iter: any;
      trace_id__iter = this.readUint8();
      value.trace_id.push(trace_id__iter);
    }
    value.span_id = [];
    for (let i = 0; i < 8; i++) {
      let span_id__iter: any;
      span_id__iter = this.readUint8();
      value.span_id.push(span_id__iter);
    }
    value.attributes = [];
    const attributes_length = this.readUint8();
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    return value;
  }
}

/**
 * Body of a profiles Batch after decompression. v0.1 stores opaque pprof_gz blobs; the structured schema lands in v0.4.
 */
export interface ProfilesBatchInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  samples: ProfileBlobInput[];
}

/**
 * Body of a profiles Batch after decompression. v0.1 stores opaque pprof_gz blobs; the structured schema lands in v0.4.
 */
export interface ProfilesBatchOutput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  samples: ProfileBlobOutput[];
}

export type ProfilesBatch = ProfilesBatchOutput;

export class ProfilesBatchEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: ProfilesBatchInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: ProfilesBatchInput): void {
    this.writeLength(value.samples.length, "uint32", "big_endian");
    for (let value_samples__iter_index = 0; value_samples__iter_index < value.samples.length; value_samples__iter_index++) {
      const value_samples__iter = value.samples[value_samples__iter_index];
      const encoder_value_samples__iter = new ProfileBlobEncoder();
      this.beginNested(encoder_value_samples__iter);
      encoder_value_samples__iter.encodeContent(value_samples__iter);
      this.endNested(encoder_value_samples__iter);
    }
  }

  /**
   * Calculate the encoded size of a ProfilesBatch value.
   */
  calculateSize(value: ProfilesBatchInput): number {
    let size = 0;
    {
      const samples_encoder = new ProfileBlobEncoder();
      for (const samples_item of value.samples) {
        size += samples_encoder.calculateSize(samples_item);
      }
    }
    size += 4; // samples length prefix (uint32)
    return size;
  }
}

export class ProfilesBatchDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): ProfilesBatchOutput {
    const value: any = {};

    value.samples = [];
    const samples_length = this.readUint32("big_endian");
    const samples_length_checked = this.checkItemCount(samples_length, 184);
    for (let i = 0; i < samples_length_checked; i++) {
      let samples__iter: any;
      samples__iter = {};
      samples__iter.ts_unix_nano = this.readUint64("big_endian");
      samples__iter.duration_nano = this.readUint64("big_endian");
      samples__iter.labels = [];
      const samples__iter_labels_length = this.readUint16("big_endian");
      const samples__iter_labels_length_checked = this.checkItemCount(samples__iter_labels_length, 24);
      for (let i = 0; i < samples__iter_labels_length_checked; i++) {
        let samples__iter_labels__iter: any;
        samples__iter_labels__iter = {};
        const samples__iter_labels__iter_key_length = this.readUint8();
        samples__iter_labels__iter.key = this.decodeText(this.readBytesSlice(samples__iter_labels__iter_key_length), "utf8", "big_endian");
        const samples__iter_labels__iter_value_length = this.readUint16("big_endian");
        samples__iter_labels__iter.value = this.decodeText(this.readBytesSlice(samples__iter_labels__iter_value_length), "utf8", "big_endian");
        samples__iter.labels.push(samples__iter_labels__iter);
      }
      samples__iter.format = this.readUint8();
      samples__iter.data = [];
      const samples__iter_data_length = this.readUint32("big_endian");
      const samples__iter_data_length_checked = this.checkItemCount(samples__iter_data_length, 8);
      for (let i = 0; i < samples__iter_data_length_checked; i++) {
        let samples__iter_data__iter: any;
        samples__iter_data__iter = this.readUint8();
        samples__iter.data.push(samples__iter_data__iter);
      }
      value.samples.push(samples__iter);
    }
    return value;
  }
}

export interface ProfileBlobInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  duration_nano: bigint;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairInput[];
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  format: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  data: number[];
}

export interface ProfileBlobOutput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  duration_nano: bigint;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  labels: LabelPairOutput[];
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  format: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  data: number[];
}

export type ProfileBlob = ProfileBlobOutput;

export class ProfileBlobEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: ProfileBlobInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: ProfileBlobInput): void {
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint64(value.duration_nano, "big_endian");
    this.writeLength(value.labels.length, "uint16", "big_endian");
    for (let value_labels__iter_index = 0; value_labels__iter_index < value.labels.length; value_labels__iter_index++) {
      const value_labels__iter = value.labels[value_labels__iter_index];
      const encoder_value_labels__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_labels__iter);
      encoder_value_labels__iter.encodeContent(value_labels__iter);
      this.endNested(encoder_value_labels__iter);
    }
    this.writeUint8(value.format);
    this.writeLength(value.data.length, "uint32", "big_endian");
    for (let value_data__iter_index = 0; value_data__iter_index < value.data.length; value_data__iter_index++) {
      const value_data__iter = value.data[value_data__iter_index];
      this.writeUint8(value_data__iter);
    }
  }

  /**
   * Calculate the encoded size of a ProfileBlob value.
   */
  calculateSize(value: ProfileBlobInput): number {
    let size = 0;
    size += 16; // ts_unix_nano + duration_nano
    {
      const labels_encoder = new LabelPairEncoder();
      for (const labels_item of value.labels) {
        size += labels_encoder.calculateSize(labels_item);
      }
    }
    size += 3; // labels length prefix (uint16) + format
    size += value.data.length;
    size += 4; // data length prefix (uint32)
    return size;
  }
}

export class ProfileBlobDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): ProfileBlobOutput {
    const value: any = {};

    value.ts_unix_nano = this.readUint64("big_endian");
    value.duration_nano = this.readUint64("big_endian");
    value.labels = [];
    const labels_length = this.readUint16("big_endian");
    const labels_length_checked = this.checkItemCount(labels_length, 24);
    for (let i = 0; i < labels_length_checked; i++) {
      let labels__iter: any;
      labels__iter = {};
      const labels__iter_key_length = this.readUint8();
      labels__iter.key = this.decodeText(this.readBytesSlice(labels__iter_key_length), "utf8", "big_endian");
      const labels__iter_value_length = this.readUint16("big_endian");
      labels__iter.value = this.decodeText(this.readBytesSlice(labels__iter_value_length), "utf8", "big_endian");
      value.labels.push(labels__iter);
    }
    value.format = this.readUint8();
    value.data = [];
    const data_length = this.readUint32("big_endian");
    const data_length_checked = this.checkItemCount(data_length, 8);
    for (let i = 0; i < data_length_checked; i++) {
      let data__iter: any;
      data__iter = this.readUint8();
      value.data.push(data__iter);
    }
    return value;
  }
}

/**
 * Body of a Batch whose signal is Dummy (0xFF). v0.1-only placeholder used to exercise the storage pipeline before any real signal lands. Goes away when the first real signal arrives.
 */
export interface DummyBatchInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  records: DummyRecordInput[];
}

/**
 * Body of a Batch whose signal is Dummy (0xFF). v0.1-only placeholder used to exercise the storage pipeline before any real signal lands. Goes away when the first real signal arrives.
 */
export interface DummyBatchOutput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  records: DummyRecordOutput[];
}

export type DummyBatch = DummyBatchOutput;

export class DummyBatchEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DummyBatchInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DummyBatchInput): void {
    this.writeLength(value.records.length, "uint32", "big_endian");
    for (let value_records__iter_index = 0; value_records__iter_index < value.records.length; value_records__iter_index++) {
      const value_records__iter = value.records[value_records__iter_index];
      const encoder_value_records__iter = new DummyRecordEncoder();
      this.beginNested(encoder_value_records__iter);
      encoder_value_records__iter.encodeContent(value_records__iter);
      this.endNested(encoder_value_records__iter);
    }
  }

  /**
   * Calculate the encoded size of a DummyBatch value.
   */
  calculateSize(value: DummyBatchInput): number {
    let size = 0;
    {
      const records_encoder = new DummyRecordEncoder();
      for (const records_item of value.records) {
        size += records_encoder.calculateSize(records_item);
      }
    }
    size += 4; // records length prefix (uint32)
    return size;
  }
}

export class DummyBatchDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DummyBatchOutput {
    const value: any = {};

    value.records = [];
    const records_length = this.readUint32("big_endian");
    const records_length_checked = this.checkItemCount(records_length, 112);
    for (let i = 0; i < records_length_checked; i++) {
      let records__iter: any;
      records__iter = {};
      records__iter.ts_unix_nano = this.readUint64("big_endian");
      const records__iter_key_length = this.readUint16("big_endian");
      records__iter.key = this.decodeText(this.readBytesSlice(records__iter_key_length), "utf8", "big_endian");
      records__iter.value = [];
      const records__iter_value_length = this.readUint32("big_endian");
      const records__iter_value_length_checked = this.checkItemCount(records__iter_value_length, 8);
      for (let i = 0; i < records__iter_value_length_checked; i++) {
        let records__iter_value__iter: any;
        records__iter_value__iter = this.readUint8();
        records__iter.value.push(records__iter_value__iter);
      }
      value.records.push(records__iter);
    }
    return value;
  }
}

/**
 * v0.1-only record type. A timestamp, an arbitrary key, and an opaque value. The storage layer treats this as the single record shape until real signals come online.
 */
export interface DummyRecordInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  key: string;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  value: number[];
}

/**
 * v0.1-only record type. A timestamp, an arbitrary key, and an opaque value. The storage layer treats this as the single record shape until real signals come online.
 */
export interface DummyRecordOutput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  key: string;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  value: number[];
}

export type DummyRecord = DummyRecordOutput;

export class DummyRecordEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DummyRecordInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DummyRecordInput): void {
    this.writeUint64(value.ts_unix_nano, "big_endian");
    const value_key_bytes = new globalThis.TextEncoder().encode(value.key);
    this.writeLength(value_key_bytes.length, "uint16", "big_endian");
    for (const byte of value_key_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.value.length, "uint32", "big_endian");
    for (let value_value__iter_index = 0; value_value__iter_index < value.value.length; value_value__iter_index++) {
      const value_value__iter = value.value[value_value__iter_index];
      this.writeUint8(value_value__iter);
    }
  }

  /**
   * Calculate the encoded size of a DummyRecord value.
   */
  calculateSize(value: DummyRecordInput): number {
    let size = 0;
    size += 8; // ts_unix_nano
    size += new globalThis.TextEncoder().encode(value.key).length;
    size += 2; // key length prefix (uint16)
    size += value.value.length;
    size += 4; // value length prefix (uint32)
    return size;
  }
}

export class DummyRecordDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DummyRecordOutput {
    const value: any = {};

    value.ts_unix_nano = this.readUint64("big_endian");
    const key_length = this.readUint16("big_endian");
    value.key = this.decodeText(this.readBytesSlice(key_length), "utf8", "big_endian");
    value.value = [];
    const value_length = this.readUint32("big_endian");
    const value_length_checked = this.checkItemCount(value_length, 8);
    for (let i = 0; i < value_length_checked; i++) {
      let value__iter: any;
      value__iter = this.readUint8();
      value.value.push(value__iter);
    }
    return value;
  }
}

/**
 * Protocol-v2 canonical structured metrics payload. Unlike MetricsBatch v1, structured values are never exploded into synthetic scalar series. A fixed magic prefix makes WAL replay and defensive decoders distinguish it from positional v1 payloads.
 */
export interface MetricsBatchV2Input {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  descriptors: MetricDescriptorV2Input[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  points: MetricPointV2Input[];
}

/**
 * Protocol-v2 canonical structured metrics payload. Unlike MetricsBatch v1, structured values are never exploded into synthetic scalar series. A fixed magic prefix makes WAL replay and defensive decoders distinguish it from positional v1 payloads.
 */
export interface MetricsBatchV2Output {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  magic: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  descriptors: MetricDescriptorV2Output[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  points: MetricPointV2Output[];
}

export type MetricsBatchV2 = MetricsBatchV2Output;

export class MetricsBatchV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricsBatchV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricsBatchV2Input): void {
    this.writeUint32(1397568000, "big_endian");
    this.writeLength(value.descriptors.length, "uint32", "big_endian");
    for (let value_descriptors__iter_index = 0; value_descriptors__iter_index < value.descriptors.length; value_descriptors__iter_index++) {
      const value_descriptors__iter = value.descriptors[value_descriptors__iter_index];
      const encoder_value_descriptors__iter = new MetricDescriptorV2Encoder();
      this.beginNested(encoder_value_descriptors__iter);
      encoder_value_descriptors__iter.encodeContent(value_descriptors__iter);
      this.endNested(encoder_value_descriptors__iter);
    }
    this.writeLength(value.points.length, "uint32", "big_endian");
    for (let value_points__iter_index = 0; value_points__iter_index < value.points.length; value_points__iter_index++) {
      const value_points__iter = value.points[value_points__iter_index];
      const encoder_value_points__iter = new MetricPointV2Encoder();
      this.beginNested(encoder_value_points__iter);
      encoder_value_points__iter.encodeContent(value_points__iter);
      this.endNested(encoder_value_points__iter);
    }
  }

  /**
   * Calculate the encoded size of a MetricsBatchV2 value.
   */
  calculateSize(value: MetricsBatchV2Input): number {
    let size = 0;
    size += 4; // magic (const)
    {
      const descriptors_encoder = new MetricDescriptorV2Encoder();
      for (const descriptors_item of value.descriptors) {
        size += descriptors_encoder.calculateSize(descriptors_item);
      }
    }
    size += 4; // descriptors length prefix (uint32)
    {
      const points_encoder = new MetricPointV2Encoder();
      for (const points_item of value.points) {
        size += points_encoder.calculateSize(points_item);
      }
    }
    size += 4; // points length prefix (uint32)
    return size;
  }
}

export class MetricsBatchV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricsBatchV2Output {
    const value: any = {};

    value.magic = this.readUint32("big_endian");
    if (value.magic !== 1397568000) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'magic': expected the constant 1397568000, got " + value.magic);
    }
    value.descriptors = [];
    const descriptors_length = this.readUint32("big_endian");
    const descriptors_length_checked = this.checkItemCount(descriptors_length, 152);
    for (let i = 0; i < descriptors_length_checked; i++) {
      let descriptors__iter: any;
      descriptors__iter = {};
      descriptors__iter.id = this.readUint32("big_endian");
      const descriptors__iter_name_length = this.readUint16("big_endian");
      descriptors__iter.name = this.decodeText(this.readBytesSlice(descriptors__iter_name_length), "utf8", "big_endian");
      const descriptors__iter_description_length = this.readUint16("big_endian");
      descriptors__iter.description = this.decodeText(this.readBytesSlice(descriptors__iter_description_length), "utf8", "big_endian");
      const descriptors__iter_unit_length = this.readUint16("big_endian");
      descriptors__iter.unit = this.decodeText(this.readBytesSlice(descriptors__iter_unit_length), "utf8", "big_endian");
      descriptors__iter.metric_kind = this.readUint8();
      descriptors__iter.temporality = this.readUint8();
      descriptors__iter.monotonic = this.readUint8();
      descriptors__iter.resource_attrs = [];
      const descriptors__iter_resource_attrs_length = this.readUint16("big_endian");
      const descriptors__iter_resource_attrs_length_checked = this.checkItemCount(descriptors__iter_resource_attrs_length, 24);
      for (let i = 0; i < descriptors__iter_resource_attrs_length_checked; i++) {
        let descriptors__iter_resource_attrs__iter: any;
        descriptors__iter_resource_attrs__iter = {};
        const descriptors__iter_resource_attrs__iter_key_length = this.readUint8();
        descriptors__iter_resource_attrs__iter.key = this.decodeText(this.readBytesSlice(descriptors__iter_resource_attrs__iter_key_length), "utf8", "big_endian");
        const descriptors__iter_resource_attrs__iter_value_length = this.readUint16("big_endian");
        descriptors__iter_resource_attrs__iter.value = this.decodeText(this.readBytesSlice(descriptors__iter_resource_attrs__iter_value_length), "utf8", "big_endian");
        descriptors__iter.resource_attrs.push(descriptors__iter_resource_attrs__iter);
      }
      const descriptors__iter_scope_name_length = this.readUint8();
      descriptors__iter.scope_name = this.decodeText(this.readBytesSlice(descriptors__iter_scope_name_length), "utf8", "big_endian");
      const descriptors__iter_scope_version_length = this.readUint8();
      descriptors__iter.scope_version = this.decodeText(this.readBytesSlice(descriptors__iter_scope_version_length), "utf8", "big_endian");
      descriptors__iter.scope_attrs = [];
      const descriptors__iter_scope_attrs_length = this.readUint16("big_endian");
      const descriptors__iter_scope_attrs_length_checked = this.checkItemCount(descriptors__iter_scope_attrs_length, 24);
      for (let i = 0; i < descriptors__iter_scope_attrs_length_checked; i++) {
        let descriptors__iter_scope_attrs__iter: any;
        descriptors__iter_scope_attrs__iter = {};
        const descriptors__iter_scope_attrs__iter_key_length = this.readUint8();
        descriptors__iter_scope_attrs__iter.key = this.decodeText(this.readBytesSlice(descriptors__iter_scope_attrs__iter_key_length), "utf8", "big_endian");
        const descriptors__iter_scope_attrs__iter_value_length = this.readUint16("big_endian");
        descriptors__iter_scope_attrs__iter.value = this.decodeText(this.readBytesSlice(descriptors__iter_scope_attrs__iter_value_length), "utf8", "big_endian");
        descriptors__iter.scope_attrs.push(descriptors__iter_scope_attrs__iter);
      }
      value.descriptors.push(descriptors__iter);
    }
    value.points = [];
    const points_length = this.readUint32("big_endian");
    const points_length_checked = this.checkItemCount(points_length, 304);
    for (let i = 0; i < points_length_checked; i++) {
      let points__iter: any;
      points__iter = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new ScalarPointV2Decoder(this.inputBytes, points__iter));
          points__iter.value = { type: 'ScalarPointV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new HistogramPointV2Decoder(this.inputBytes, points__iter));
          points__iter.value = { type: 'HistogramPointV2', value: decodedValue };
        } else if (discriminator === 3) {
          const decodedValue = this.decodeWith(new ExponentialHistogramPointV2Decoder(this.inputBytes, points__iter));
          points__iter.value = { type: 'ExponentialHistogramPointV2', value: decodedValue };
        } else if (discriminator === 4) {
          const decodedValue = this.decodeWith(new SummaryPointV2Decoder(this.inputBytes, points__iter));
          points__iter.value = { type: 'SummaryPointV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      value.points.push(points__iter);
    }
    return value;
  }
}

/**
 * Batch-local metric identity and common OpenTelemetry/Prometheus metadata.
 */
export interface MetricDescriptorV2Input {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  id: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  name: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  description: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  unit: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  metric_kind: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  temporality: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  monotonic: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  resource_attrs: LabelPairInput[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  scope_name: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  scope_version: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  scope_attrs: LabelPairInput[];
}

/**
 * Batch-local metric identity and common OpenTelemetry/Prometheus metadata.
 */
export interface MetricDescriptorV2Output {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  id: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  name: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  description: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  unit: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  metric_kind: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  temporality: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  monotonic: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  resource_attrs: LabelPairOutput[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  scope_name: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint8
   */
  scope_version: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  scope_attrs: LabelPairOutput[];
}

export type MetricDescriptorV2 = MetricDescriptorV2Output;

export class MetricDescriptorV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricDescriptorV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricDescriptorV2Input): void {
    this.writeUint32(value.id, "big_endian");
    const value_name_bytes = new globalThis.TextEncoder().encode(value.name);
    this.writeLength(value_name_bytes.length, "uint16", "big_endian");
    for (const byte of value_name_bytes) {
      this.writeUint8(byte);
    }
    const value_description_bytes = new globalThis.TextEncoder().encode(value.description);
    this.writeLength(value_description_bytes.length, "uint16", "big_endian");
    for (const byte of value_description_bytes) {
      this.writeUint8(byte);
    }
    const value_unit_bytes = new globalThis.TextEncoder().encode(value.unit);
    this.writeLength(value_unit_bytes.length, "uint16", "big_endian");
    for (const byte of value_unit_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint8(value.metric_kind);
    this.writeUint8(value.temporality);
    this.writeUint8(value.monotonic);
    this.writeLength(value.resource_attrs.length, "uint16", "big_endian");
    for (let value_resource_attrs__iter_index = 0; value_resource_attrs__iter_index < value.resource_attrs.length; value_resource_attrs__iter_index++) {
      const value_resource_attrs__iter = value.resource_attrs[value_resource_attrs__iter_index];
      const encoder_value_resource_attrs__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_resource_attrs__iter);
      encoder_value_resource_attrs__iter.encodeContent(value_resource_attrs__iter);
      this.endNested(encoder_value_resource_attrs__iter);
    }
    const value_scope_name_bytes = new globalThis.TextEncoder().encode(value.scope_name);
    this.writeLength(value_scope_name_bytes.length, "uint8", "big_endian");
    for (const byte of value_scope_name_bytes) {
      this.writeUint8(byte);
    }
    const value_scope_version_bytes = new globalThis.TextEncoder().encode(value.scope_version);
    this.writeLength(value_scope_version_bytes.length, "uint8", "big_endian");
    for (const byte of value_scope_version_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.scope_attrs.length, "uint16", "big_endian");
    for (let value_scope_attrs__iter_index = 0; value_scope_attrs__iter_index < value.scope_attrs.length; value_scope_attrs__iter_index++) {
      const value_scope_attrs__iter = value.scope_attrs[value_scope_attrs__iter_index];
      const encoder_value_scope_attrs__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_scope_attrs__iter);
      encoder_value_scope_attrs__iter.encodeContent(value_scope_attrs__iter);
      this.endNested(encoder_value_scope_attrs__iter);
    }
  }

  /**
   * Calculate the encoded size of a MetricDescriptorV2 value.
   */
  calculateSize(value: MetricDescriptorV2Input): number {
    let size = 0;
    size += 4; // id
    size += new globalThis.TextEncoder().encode(value.name).length;
    size += 2; // name length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.description).length;
    size += 2; // description length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.unit).length;
    size += 5; // unit length prefix (uint16) + metric_kind + temporality + monotonic
    {
      const resource_attrs_encoder = new LabelPairEncoder();
      for (const resource_attrs_item of value.resource_attrs) {
        size += resource_attrs_encoder.calculateSize(resource_attrs_item);
      }
    }
    size += 2; // resource_attrs length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.scope_name).length;
    size += 1; // scope_name length prefix (uint8)
    size += new globalThis.TextEncoder().encode(value.scope_version).length;
    size += 1; // scope_version length prefix (uint8)
    {
      const scope_attrs_encoder = new LabelPairEncoder();
      for (const scope_attrs_item of value.scope_attrs) {
        size += scope_attrs_encoder.calculateSize(scope_attrs_item);
      }
    }
    size += 2; // scope_attrs length prefix (uint16)
    return size;
  }
}

export class MetricDescriptorV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricDescriptorV2Output {
    const value: any = {};

    value.id = this.readUint32("big_endian");
    const name_length = this.readUint16("big_endian");
    value.name = this.decodeText(this.readBytesSlice(name_length), "utf8", "big_endian");
    const description_length = this.readUint16("big_endian");
    value.description = this.decodeText(this.readBytesSlice(description_length), "utf8", "big_endian");
    const unit_length = this.readUint16("big_endian");
    value.unit = this.decodeText(this.readBytesSlice(unit_length), "utf8", "big_endian");
    value.metric_kind = this.readUint8();
    value.temporality = this.readUint8();
    value.monotonic = this.readUint8();
    value.resource_attrs = [];
    const resource_attrs_length = this.readUint16("big_endian");
    const resource_attrs_length_checked = this.checkItemCount(resource_attrs_length, 24);
    for (let i = 0; i < resource_attrs_length_checked; i++) {
      let resource_attrs__iter: any;
      resource_attrs__iter = {};
      const resource_attrs__iter_key_length = this.readUint8();
      resource_attrs__iter.key = this.decodeText(this.readBytesSlice(resource_attrs__iter_key_length), "utf8", "big_endian");
      const resource_attrs__iter_value_length = this.readUint16("big_endian");
      resource_attrs__iter.value = this.decodeText(this.readBytesSlice(resource_attrs__iter_value_length), "utf8", "big_endian");
      value.resource_attrs.push(resource_attrs__iter);
    }
    const scope_name_length = this.readUint8();
    value.scope_name = this.decodeText(this.readBytesSlice(scope_name_length), "utf8", "big_endian");
    const scope_version_length = this.readUint8();
    value.scope_version = this.decodeText(this.readBytesSlice(scope_version_length), "utf8", "big_endian");
    value.scope_attrs = [];
    const scope_attrs_length = this.readUint16("big_endian");
    const scope_attrs_length_checked = this.checkItemCount(scope_attrs_length, 24);
    for (let i = 0; i < scope_attrs_length_checked; i++) {
      let scope_attrs__iter: any;
      scope_attrs__iter = {};
      const scope_attrs__iter_key_length = this.readUint8();
      scope_attrs__iter.key = this.decodeText(this.readBytesSlice(scope_attrs__iter_key_length), "utf8", "big_endian");
      const scope_attrs__iter_value_length = this.readUint16("big_endian");
      scope_attrs__iter.value = this.decodeText(this.readBytesSlice(scope_attrs__iter_value_length), "utf8", "big_endian");
      value.scope_attrs.push(scope_attrs__iter);
    }
    return value;
  }
}

/**
 * A tagged canonical metric point. Tag 1 scalar, 2 explicit histogram, 3 exponential/native histogram, 4 summary.
 */
export interface MetricPointV2Input {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 4
   * - ScalarPointV2 (when value === 1)
   * - HistogramPointV2 (when value === 2)
   * - ExponentialHistogramPointV2 (when value === 3)
   * - SummaryPointV2 (when value === 4)
   */
  value: { type: 'ScalarPointV2'; value: ScalarPointV2Input } | { type: 'HistogramPointV2'; value: HistogramPointV2Input } | { type: 'ExponentialHistogramPointV2'; value: ExponentialHistogramPointV2Input } | { type: 'SummaryPointV2'; value: SummaryPointV2Input };
}

/**
 * A tagged canonical metric point. Tag 1 scalar, 2 explicit histogram, 3 exponential/native histogram, 4 summary.
 */
export interface MetricPointV2Output {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 4
   * - ScalarPointV2 (when value === 1)
   * - HistogramPointV2 (when value === 2)
   * - ExponentialHistogramPointV2 (when value === 3)
   * - SummaryPointV2 (when value === 4)
   */
  value: { type: 'ScalarPointV2'; value: ScalarPointV2Output } | { type: 'HistogramPointV2'; value: HistogramPointV2Output } | { type: 'ExponentialHistogramPointV2'; value: ExponentialHistogramPointV2Output } | { type: 'SummaryPointV2'; value: SummaryPointV2Output };
}

export type MetricPointV2 = MetricPointV2Output;

/**
 * Variant tags for MetricPointV2.value
 */
export const enum MetricPointV2ValueVariant {
  ScalarPointV2 = 'ScalarPointV2',
  HistogramPointV2 = 'HistogramPointV2',
  ExponentialHistogramPointV2 = 'ExponentialHistogramPointV2',
  SummaryPointV2 = 'SummaryPointV2',
}

export class MetricPointV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricPointV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricPointV2Input): void {
    if (value.value.type === 'ScalarPointV2') {
      const encoder_value = new ScalarPointV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    }
    else if (value.value.type === 'HistogramPointV2') {
      const encoder_value = new HistogramPointV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    }
    else if (value.value.type === 'ExponentialHistogramPointV2') {
      const encoder_value = new ExponentialHistogramPointV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    }
    else if (value.value.type === 'SummaryPointV2') {
      const encoder_value = new SummaryPointV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type: ${(value.value as any).type}`);
    }
  }

  /**
   * Calculate the encoded size of a MetricPointV2 value.
   */
  calculateSize(value: MetricPointV2Input): number {
    let size = 0;
    if (value.value.type === 'ScalarPointV2') {
      size += new ScalarPointV2Encoder().calculateSize(value.value.value);
    } else if (value.value.type === 'HistogramPointV2') {
      size += new HistogramPointV2Encoder().calculateSize(value.value.value);
    } else if (value.value.type === 'ExponentialHistogramPointV2') {
      size += new ExponentialHistogramPointV2Encoder().calculateSize(value.value.value);
    } else if (value.value.type === 'SummaryPointV2') {
      size += new SummaryPointV2Encoder().calculateSize(value.value.value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type for value: ${(value.value as any).type}`);
    }
    return size;
  }
}

export class MetricPointV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricPointV2Output {
    const value: any = {};

    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new ScalarPointV2Decoder(this.inputBytes, value));
        value.value = { type: 'ScalarPointV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new HistogramPointV2Decoder(this.inputBytes, value));
        value.value = { type: 'HistogramPointV2', value: decodedValue };
      } else if (discriminator === 3) {
        const decodedValue = this.decodeWith(new ExponentialHistogramPointV2Decoder(this.inputBytes, value));
        value.value = { type: 'ExponentialHistogramPointV2', value: decodedValue };
      } else if (discriminator === 4) {
        const decodedValue = this.decodeWith(new SummaryPointV2Decoder(this.inputBytes, value));
        value.value = { type: 'SummaryPointV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    return value;
  }
}

/**
 * An exact signed integer or IEEE-754 double point.
 */
export interface ScalarPointV2Input {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Input[];
  /**
   * Lossless scalar value union.
   */
  number: MetricNumberV2Input;
}

/**
 * An exact signed integer or IEEE-754 double point.
 */
export interface ScalarPointV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Output[];
  /**
   * Lossless scalar value union.
   */
  number: MetricNumberV2Output;
}

export type ScalarPointV2 = ScalarPointV2Output;

export class ScalarPointV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: ScalarPointV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: ScalarPointV2Input): void {
    this.writeUint8(1);
    this.writeUint32(value.descriptor_id, "big_endian");
    this.writeUint64(value.start_unix_nano, "big_endian");
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint32(value.flags, "big_endian");
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
    this.writeLength(value.exemplars.length, "uint16", "big_endian");
    for (let value_exemplars__iter_index = 0; value_exemplars__iter_index < value.exemplars.length; value_exemplars__iter_index++) {
      const value_exemplars__iter = value.exemplars[value_exemplars__iter_index];
      const encoder_value_exemplars__iter = new MetricExemplarV2Encoder();
      this.beginNested(encoder_value_exemplars__iter);
      encoder_value_exemplars__iter.encodeContent(value_exemplars__iter);
      this.endNested(encoder_value_exemplars__iter);
    }
    const encoder_number = new MetricNumberV2Encoder();
    this.beginNested(encoder_number);
    encoder_number.encodeContent(value.number);
    this.endNested(encoder_number);
  }

  /**
   * Calculate the encoded size of a ScalarPointV2 value.
   */
  calculateSize(value: ScalarPointV2Input): number {
    let size = 0;
    size += 25; // tag (const) + descriptor_id + start_unix_nano + ts_unix_nano + flags
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    {
      const exemplars_encoder = new MetricExemplarV2Encoder();
      for (const exemplars_item of value.exemplars) {
        size += exemplars_encoder.calculateSize(exemplars_item);
      }
    }
    size += 2; // exemplars length prefix (uint16)
    size += new MetricNumberV2Encoder().calculateSize(value.number); // number
    return size;
  }
}

export class ScalarPointV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): ScalarPointV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 1) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 1, got " + value.tag);
    }
    value.descriptor_id = this.readUint32("big_endian");
    value.start_unix_nano = this.readUint64("big_endian");
    value.ts_unix_nano = this.readUint64("big_endian");
    value.flags = this.readUint32("big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    value.exemplars = [];
    const exemplars_length = this.readUint16("big_endian");
    const exemplars_length_checked = this.checkItemCount(exemplars_length, 344);
    for (let i = 0; i < exemplars_length_checked; i++) {
      let exemplars__iter: any;
      exemplars__iter = {};
      exemplars__iter.ts_unix_nano = this.readUint64("big_endian");
      exemplars__iter.number = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new IntegerValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'IntegerValueV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new DoubleValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'DoubleValueV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      exemplars__iter.filtered_attrs = [];
      const exemplars__iter_filtered_attrs_length = this.readUint16("big_endian");
      const exemplars__iter_filtered_attrs_length_checked = this.checkItemCount(exemplars__iter_filtered_attrs_length, 24);
      for (let i = 0; i < exemplars__iter_filtered_attrs_length_checked; i++) {
        let exemplars__iter_filtered_attrs__iter: any;
        exemplars__iter_filtered_attrs__iter = {};
        const exemplars__iter_filtered_attrs__iter_key_length = this.readUint8();
        exemplars__iter_filtered_attrs__iter.key = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_key_length), "utf8", "big_endian");
        const exemplars__iter_filtered_attrs__iter_value_length = this.readUint16("big_endian");
        exemplars__iter_filtered_attrs__iter.value = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_value_length), "utf8", "big_endian");
        exemplars__iter.filtered_attrs.push(exemplars__iter_filtered_attrs__iter);
      }
      exemplars__iter.trace_id = [];
      for (let i = 0; i < 16; i++) {
        let exemplars__iter_trace_id__iter: any;
        exemplars__iter_trace_id__iter = this.readUint8();
        exemplars__iter.trace_id.push(exemplars__iter_trace_id__iter);
      }
      exemplars__iter.span_id = [];
      for (let i = 0; i < 8; i++) {
        let exemplars__iter_span_id__iter: any;
        exemplars__iter_span_id__iter = this.readUint8();
        exemplars__iter.span_id.push(exemplars__iter_span_id__iter);
      }
      value.exemplars.push(exemplars__iter);
    }
    value.number = {};
    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new IntegerValueV2Decoder(this.inputBytes, value.number));
        value.number.value = { type: 'IntegerValueV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new DoubleValueV2Decoder(this.inputBytes, value.number));
        value.number.value = { type: 'DoubleValueV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    return value;
  }
}

/**
 * Explicit-bound histogram; bucket_counts length must equal explicit_bounds length + 1.
 */
export interface HistogramPointV2Input {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Input[];
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  count: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_sum: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  sum: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_min: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  min: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_max: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  max: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  explicit_bounds: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  bucket_counts: bigint[];
}

/**
 * Explicit-bound histogram; bucket_counts length must equal explicit_bounds length + 1.
 */
export interface HistogramPointV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Output[];
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  count: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_sum: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  sum: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_min: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  min: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_max: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  max: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  explicit_bounds: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  bucket_counts: bigint[];
}

export type HistogramPointV2 = HistogramPointV2Output;

export class HistogramPointV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: HistogramPointV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: HistogramPointV2Input): void {
    this.writeUint8(2);
    this.writeUint32(value.descriptor_id, "big_endian");
    this.writeUint64(value.start_unix_nano, "big_endian");
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint32(value.flags, "big_endian");
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
    this.writeLength(value.exemplars.length, "uint16", "big_endian");
    for (let value_exemplars__iter_index = 0; value_exemplars__iter_index < value.exemplars.length; value_exemplars__iter_index++) {
      const value_exemplars__iter = value.exemplars[value_exemplars__iter_index];
      const encoder_value_exemplars__iter = new MetricExemplarV2Encoder();
      this.beginNested(encoder_value_exemplars__iter);
      encoder_value_exemplars__iter.encodeContent(value_exemplars__iter);
      this.endNested(encoder_value_exemplars__iter);
    }
    this.writeUint64(value.count, "big_endian");
    this.writeUint8(value.has_sum);
    this.writeFloat64(value.sum, "big_endian");
    this.writeUint8(value.has_min);
    this.writeFloat64(value.min, "big_endian");
    this.writeUint8(value.has_max);
    this.writeFloat64(value.max, "big_endian");
    this.writeLength(value.explicit_bounds.length, "uint32", "big_endian");
    for (let value_explicit_bounds__iter_index = 0; value_explicit_bounds__iter_index < value.explicit_bounds.length; value_explicit_bounds__iter_index++) {
      const value_explicit_bounds__iter = value.explicit_bounds[value_explicit_bounds__iter_index];
      this.writeFloat64(value_explicit_bounds__iter, "big_endian");
    }
    this.writeLength(value.bucket_counts.length, "uint32", "big_endian");
    for (let value_bucket_counts__iter_index = 0; value_bucket_counts__iter_index < value.bucket_counts.length; value_bucket_counts__iter_index++) {
      const value_bucket_counts__iter = value.bucket_counts[value_bucket_counts__iter_index];
      this.writeUint64(value_bucket_counts__iter, "big_endian");
    }
  }

  /**
   * Calculate the encoded size of a HistogramPointV2 value.
   */
  calculateSize(value: HistogramPointV2Input): number {
    let size = 0;
    size += 25; // tag (const) + descriptor_id + start_unix_nano + ts_unix_nano + flags
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    {
      const exemplars_encoder = new MetricExemplarV2Encoder();
      for (const exemplars_item of value.exemplars) {
        size += exemplars_encoder.calculateSize(exemplars_item);
      }
    }
    size += 37; // exemplars length prefix (uint16) + count + has_sum + sum + has_min + min + has_max + max
    size += value.explicit_bounds.length * 8;
    size += 4; // explicit_bounds length prefix (uint32)
    size += value.bucket_counts.length * 8;
    size += 4; // bucket_counts length prefix (uint32)
    return size;
  }
}

export class HistogramPointV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): HistogramPointV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 2) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 2, got " + value.tag);
    }
    value.descriptor_id = this.readUint32("big_endian");
    value.start_unix_nano = this.readUint64("big_endian");
    value.ts_unix_nano = this.readUint64("big_endian");
    value.flags = this.readUint32("big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    value.exemplars = [];
    const exemplars_length = this.readUint16("big_endian");
    const exemplars_length_checked = this.checkItemCount(exemplars_length, 344);
    for (let i = 0; i < exemplars_length_checked; i++) {
      let exemplars__iter: any;
      exemplars__iter = {};
      exemplars__iter.ts_unix_nano = this.readUint64("big_endian");
      exemplars__iter.number = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new IntegerValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'IntegerValueV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new DoubleValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'DoubleValueV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      exemplars__iter.filtered_attrs = [];
      const exemplars__iter_filtered_attrs_length = this.readUint16("big_endian");
      const exemplars__iter_filtered_attrs_length_checked = this.checkItemCount(exemplars__iter_filtered_attrs_length, 24);
      for (let i = 0; i < exemplars__iter_filtered_attrs_length_checked; i++) {
        let exemplars__iter_filtered_attrs__iter: any;
        exemplars__iter_filtered_attrs__iter = {};
        const exemplars__iter_filtered_attrs__iter_key_length = this.readUint8();
        exemplars__iter_filtered_attrs__iter.key = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_key_length), "utf8", "big_endian");
        const exemplars__iter_filtered_attrs__iter_value_length = this.readUint16("big_endian");
        exemplars__iter_filtered_attrs__iter.value = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_value_length), "utf8", "big_endian");
        exemplars__iter.filtered_attrs.push(exemplars__iter_filtered_attrs__iter);
      }
      exemplars__iter.trace_id = [];
      for (let i = 0; i < 16; i++) {
        let exemplars__iter_trace_id__iter: any;
        exemplars__iter_trace_id__iter = this.readUint8();
        exemplars__iter.trace_id.push(exemplars__iter_trace_id__iter);
      }
      exemplars__iter.span_id = [];
      for (let i = 0; i < 8; i++) {
        let exemplars__iter_span_id__iter: any;
        exemplars__iter_span_id__iter = this.readUint8();
        exemplars__iter.span_id.push(exemplars__iter_span_id__iter);
      }
      value.exemplars.push(exemplars__iter);
    }
    value.count = this.readUint64("big_endian");
    value.has_sum = this.readUint8();
    value.sum = this.readFloat64("big_endian");
    value.has_min = this.readUint8();
    value.min = this.readFloat64("big_endian");
    value.has_max = this.readUint8();
    value.max = this.readFloat64("big_endian");
    value.explicit_bounds = [];
    const explicit_bounds_length = this.readUint32("big_endian");
    const explicit_bounds_length_checked = this.checkItemCount(explicit_bounds_length, 64);
    for (let i = 0; i < explicit_bounds_length_checked; i++) {
      let explicit_bounds__iter: any;
      explicit_bounds__iter = this.readFloat64("big_endian");
      value.explicit_bounds.push(explicit_bounds__iter);
    }
    value.bucket_counts = [];
    const bucket_counts_length = this.readUint32("big_endian");
    const bucket_counts_length_checked = this.checkItemCount(bucket_counts_length, 64);
    for (let i = 0; i < bucket_counts_length_checked; i++) {
      let bucket_counts__iter: any;
      bucket_counts__iter = this.readUint64("big_endian");
      value.bucket_counts.push(bucket_counts__iter);
    }
    return value;
  }
}

/**
 * Exponential/native histogram with sparse positive/negative buckets, integer or float counts, optional custom bounds, and reset hint.
 */
export interface ExponentialHistogramPointV2Input {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Input[];
  /**
   * Histogram count union for integer-count and float-count native histograms.
   */
  count: MetricCountV2Input;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_sum: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  sum: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_min: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  min: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_max: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  max: number;
  /**
   * 32-bit Signed Integer
   * Fixed-width 32-bit signed integer (-2147483648 to 2147483647). Respects endianness configuration.
   */
  scale: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  zero_threshold: number;
  /**
   * Histogram count union for integer-count and float-count native histograms.
   */
  zero_count: MetricCountV2Input;
  /**
   * Sparse exponential histogram bucket run. Deltas are signed offsets; counts share one numeric representation.
   */
  positive: SparseBucketsV2Input;
  /**
   * Sparse exponential histogram bucket run. Deltas are signed offsets; counts share one numeric representation.
   */
  negative: SparseBucketsV2Input;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  custom_bounds: number[];
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  reset_hint: number;
}

/**
 * Exponential/native histogram with sparse positive/negative buckets, integer or float counts, optional custom bounds, and reset hint.
 */
export interface ExponentialHistogramPointV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Output[];
  /**
   * Histogram count union for integer-count and float-count native histograms.
   */
  count: MetricCountV2Output;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_sum: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  sum: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_min: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  min: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  has_max: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  max: number;
  /**
   * 32-bit Signed Integer
   * Fixed-width 32-bit signed integer (-2147483648 to 2147483647). Respects endianness configuration.
   */
  scale: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  zero_threshold: number;
  /**
   * Histogram count union for integer-count and float-count native histograms.
   */
  zero_count: MetricCountV2Output;
  /**
   * Sparse exponential histogram bucket run. Deltas are signed offsets; counts share one numeric representation.
   */
  positive: SparseBucketsV2Output;
  /**
   * Sparse exponential histogram bucket run. Deltas are signed offsets; counts share one numeric representation.
   */
  negative: SparseBucketsV2Output;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  custom_bounds: number[];
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  reset_hint: number;
}

export type ExponentialHistogramPointV2 = ExponentialHistogramPointV2Output;

export class ExponentialHistogramPointV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: ExponentialHistogramPointV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: ExponentialHistogramPointV2Input): void {
    this.writeUint8(3);
    this.writeUint32(value.descriptor_id, "big_endian");
    this.writeUint64(value.start_unix_nano, "big_endian");
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint32(value.flags, "big_endian");
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
    this.writeLength(value.exemplars.length, "uint16", "big_endian");
    for (let value_exemplars__iter_index = 0; value_exemplars__iter_index < value.exemplars.length; value_exemplars__iter_index++) {
      const value_exemplars__iter = value.exemplars[value_exemplars__iter_index];
      const encoder_value_exemplars__iter = new MetricExemplarV2Encoder();
      this.beginNested(encoder_value_exemplars__iter);
      encoder_value_exemplars__iter.encodeContent(value_exemplars__iter);
      this.endNested(encoder_value_exemplars__iter);
    }
    const encoder_count = new MetricCountV2Encoder();
    this.beginNested(encoder_count);
    encoder_count.encodeContent(value.count);
    this.endNested(encoder_count);
    this.writeUint8(value.has_sum);
    this.writeFloat64(value.sum, "big_endian");
    this.writeUint8(value.has_min);
    this.writeFloat64(value.min, "big_endian");
    this.writeUint8(value.has_max);
    this.writeFloat64(value.max, "big_endian");
    this.writeInt32(value.scale, "big_endian");
    this.writeFloat64(value.zero_threshold, "big_endian");
    const encoder_zero_count = new MetricCountV2Encoder();
    this.beginNested(encoder_zero_count);
    encoder_zero_count.encodeContent(value.zero_count);
    this.endNested(encoder_zero_count);
    const encoder_positive = new SparseBucketsV2Encoder();
    this.beginNested(encoder_positive);
    encoder_positive.encodeContent(value.positive);
    this.endNested(encoder_positive);
    const encoder_negative = new SparseBucketsV2Encoder();
    this.beginNested(encoder_negative);
    encoder_negative.encodeContent(value.negative);
    this.endNested(encoder_negative);
    this.writeLength(value.custom_bounds.length, "uint32", "big_endian");
    for (let value_custom_bounds__iter_index = 0; value_custom_bounds__iter_index < value.custom_bounds.length; value_custom_bounds__iter_index++) {
      const value_custom_bounds__iter = value.custom_bounds[value_custom_bounds__iter_index];
      this.writeFloat64(value_custom_bounds__iter, "big_endian");
    }
    this.writeUint8(value.reset_hint);
  }

  /**
   * Calculate the encoded size of a ExponentialHistogramPointV2 value.
   */
  calculateSize(value: ExponentialHistogramPointV2Input): number {
    let size = 0;
    size += 25; // tag (const) + descriptor_id + start_unix_nano + ts_unix_nano + flags
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    {
      const exemplars_encoder = new MetricExemplarV2Encoder();
      for (const exemplars_item of value.exemplars) {
        size += exemplars_encoder.calculateSize(exemplars_item);
      }
    }
    size += 2; // exemplars length prefix (uint16)
    size += new MetricCountV2Encoder().calculateSize(value.count); // count
    size += 39; // has_sum + sum + has_min + min + has_max + max + scale + zero_threshold
    size += new MetricCountV2Encoder().calculateSize(value.zero_count); // zero_count
    size += new SparseBucketsV2Encoder().calculateSize(value.positive); // positive
    size += new SparseBucketsV2Encoder().calculateSize(value.negative); // negative
    size += value.custom_bounds.length * 8;
    size += 5; // custom_bounds length prefix (uint32) + reset_hint
    return size;
  }
}

export class ExponentialHistogramPointV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): ExponentialHistogramPointV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 3) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 3, got " + value.tag);
    }
    value.descriptor_id = this.readUint32("big_endian");
    value.start_unix_nano = this.readUint64("big_endian");
    value.ts_unix_nano = this.readUint64("big_endian");
    value.flags = this.readUint32("big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    value.exemplars = [];
    const exemplars_length = this.readUint16("big_endian");
    const exemplars_length_checked = this.checkItemCount(exemplars_length, 344);
    for (let i = 0; i < exemplars_length_checked; i++) {
      let exemplars__iter: any;
      exemplars__iter = {};
      exemplars__iter.ts_unix_nano = this.readUint64("big_endian");
      exemplars__iter.number = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new IntegerValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'IntegerValueV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new DoubleValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'DoubleValueV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      exemplars__iter.filtered_attrs = [];
      const exemplars__iter_filtered_attrs_length = this.readUint16("big_endian");
      const exemplars__iter_filtered_attrs_length_checked = this.checkItemCount(exemplars__iter_filtered_attrs_length, 24);
      for (let i = 0; i < exemplars__iter_filtered_attrs_length_checked; i++) {
        let exemplars__iter_filtered_attrs__iter: any;
        exemplars__iter_filtered_attrs__iter = {};
        const exemplars__iter_filtered_attrs__iter_key_length = this.readUint8();
        exemplars__iter_filtered_attrs__iter.key = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_key_length), "utf8", "big_endian");
        const exemplars__iter_filtered_attrs__iter_value_length = this.readUint16("big_endian");
        exemplars__iter_filtered_attrs__iter.value = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_value_length), "utf8", "big_endian");
        exemplars__iter.filtered_attrs.push(exemplars__iter_filtered_attrs__iter);
      }
      exemplars__iter.trace_id = [];
      for (let i = 0; i < 16; i++) {
        let exemplars__iter_trace_id__iter: any;
        exemplars__iter_trace_id__iter = this.readUint8();
        exemplars__iter.trace_id.push(exemplars__iter_trace_id__iter);
      }
      exemplars__iter.span_id = [];
      for (let i = 0; i < 8; i++) {
        let exemplars__iter_span_id__iter: any;
        exemplars__iter_span_id__iter = this.readUint8();
        exemplars__iter.span_id.push(exemplars__iter_span_id__iter);
      }
      value.exemplars.push(exemplars__iter);
    }
    value.count = {};
    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new IntegerCountV2Decoder(this.inputBytes, value.count));
        value.count.value = { type: 'IntegerCountV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new FloatCountV2Decoder(this.inputBytes, value.count));
        value.count.value = { type: 'FloatCountV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    value.has_sum = this.readUint8();
    value.sum = this.readFloat64("big_endian");
    value.has_min = this.readUint8();
    value.min = this.readFloat64("big_endian");
    value.has_max = this.readUint8();
    value.max = this.readFloat64("big_endian");
    value.scale = this.readInt32("big_endian");
    value.zero_threshold = this.readFloat64("big_endian");
    value.zero_count = {};
    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new IntegerCountV2Decoder(this.inputBytes, value.zero_count));
        value.zero_count.value = { type: 'IntegerCountV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new FloatCountV2Decoder(this.inputBytes, value.zero_count));
        value.zero_count.value = { type: 'FloatCountV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    value.positive = {};
    value.positive.offset = this.readInt32("big_endian");
    value.positive.deltas = [];
    const positive_deltas_length = this.readUint32("big_endian");
    const positive_deltas_length_checked = this.checkItemCount(positive_deltas_length, 32);
    for (let i = 0; i < positive_deltas_length_checked; i++) {
      let positive_deltas__iter: any;
      positive_deltas__iter = this.readInt32("big_endian");
      value.positive.deltas.push(positive_deltas__iter);
    }
    value.positive.counts = [];
    const positive_counts_length = this.readUint32("big_endian");
    const positive_counts_length_checked = this.checkItemCount(positive_counts_length, 72);
    for (let i = 0; i < positive_counts_length_checked; i++) {
      let positive_counts__iter: any;
      positive_counts__iter = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new IntegerCountV2Decoder(this.inputBytes, positive_counts__iter));
          positive_counts__iter.value = { type: 'IntegerCountV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new FloatCountV2Decoder(this.inputBytes, positive_counts__iter));
          positive_counts__iter.value = { type: 'FloatCountV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      value.positive.counts.push(positive_counts__iter);
    }
    value.negative = {};
    value.negative.offset = this.readInt32("big_endian");
    value.negative.deltas = [];
    const negative_deltas_length = this.readUint32("big_endian");
    const negative_deltas_length_checked = this.checkItemCount(negative_deltas_length, 32);
    for (let i = 0; i < negative_deltas_length_checked; i++) {
      let negative_deltas__iter: any;
      negative_deltas__iter = this.readInt32("big_endian");
      value.negative.deltas.push(negative_deltas__iter);
    }
    value.negative.counts = [];
    const negative_counts_length = this.readUint32("big_endian");
    const negative_counts_length_checked = this.checkItemCount(negative_counts_length, 72);
    for (let i = 0; i < negative_counts_length_checked; i++) {
      let negative_counts__iter: any;
      negative_counts__iter = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new IntegerCountV2Decoder(this.inputBytes, negative_counts__iter));
          negative_counts__iter.value = { type: 'IntegerCountV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new FloatCountV2Decoder(this.inputBytes, negative_counts__iter));
          negative_counts__iter.value = { type: 'FloatCountV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      value.negative.counts.push(negative_counts__iter);
    }
    value.custom_bounds = [];
    const custom_bounds_length = this.readUint32("big_endian");
    const custom_bounds_length_checked = this.checkItemCount(custom_bounds_length, 64);
    for (let i = 0; i < custom_bounds_length_checked; i++) {
      let custom_bounds__iter: any;
      custom_bounds__iter = this.readFloat64("big_endian");
      value.custom_bounds.push(custom_bounds__iter);
    }
    value.reset_hint = this.readUint8();
    return value;
  }
}

/**
 * Summary point with exact count, sum, and sorted quantile/value pairs.
 */
export interface SummaryPointV2Input {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairInput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Input[];
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  count: bigint;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  sum: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  quantiles: QuantileValueV2Input[];
}

/**
 * Summary point with exact count, sum, and sorted quantile/value pairs.
 */
export interface SummaryPointV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  descriptor_id: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  start_unix_nano: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  flags: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  attributes: LabelPairOutput[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  exemplars: MetricExemplarV2Output[];
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  count: bigint;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  sum: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  quantiles: QuantileValueV2Output[];
}

export type SummaryPointV2 = SummaryPointV2Output;

export class SummaryPointV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SummaryPointV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SummaryPointV2Input): void {
    this.writeUint8(4);
    this.writeUint32(value.descriptor_id, "big_endian");
    this.writeUint64(value.start_unix_nano, "big_endian");
    this.writeUint64(value.ts_unix_nano, "big_endian");
    this.writeUint32(value.flags, "big_endian");
    this.writeLength(value.attributes.length, "uint16", "big_endian");
    for (let value_attributes__iter_index = 0; value_attributes__iter_index < value.attributes.length; value_attributes__iter_index++) {
      const value_attributes__iter = value.attributes[value_attributes__iter_index];
      const encoder_value_attributes__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_attributes__iter);
      encoder_value_attributes__iter.encodeContent(value_attributes__iter);
      this.endNested(encoder_value_attributes__iter);
    }
    this.writeLength(value.exemplars.length, "uint16", "big_endian");
    for (let value_exemplars__iter_index = 0; value_exemplars__iter_index < value.exemplars.length; value_exemplars__iter_index++) {
      const value_exemplars__iter = value.exemplars[value_exemplars__iter_index];
      const encoder_value_exemplars__iter = new MetricExemplarV2Encoder();
      this.beginNested(encoder_value_exemplars__iter);
      encoder_value_exemplars__iter.encodeContent(value_exemplars__iter);
      this.endNested(encoder_value_exemplars__iter);
    }
    this.writeUint64(value.count, "big_endian");
    this.writeFloat64(value.sum, "big_endian");
    this.writeLength(value.quantiles.length, "uint16", "big_endian");
    for (let value_quantiles__iter_index = 0; value_quantiles__iter_index < value.quantiles.length; value_quantiles__iter_index++) {
      const value_quantiles__iter = value.quantiles[value_quantiles__iter_index];
      const encoder_value_quantiles__iter = new QuantileValueV2Encoder();
      this.beginNested(encoder_value_quantiles__iter);
      encoder_value_quantiles__iter.encodeContent(value_quantiles__iter);
      this.endNested(encoder_value_quantiles__iter);
    }
  }

  /**
   * Calculate the encoded size of a SummaryPointV2 value.
   */
  calculateSize(value: SummaryPointV2Input): number {
    let size = 0;
    size += 25; // tag (const) + descriptor_id + start_unix_nano + ts_unix_nano + flags
    {
      const attributes_encoder = new LabelPairEncoder();
      for (const attributes_item of value.attributes) {
        size += attributes_encoder.calculateSize(attributes_item);
      }
    }
    size += 2; // attributes length prefix (uint16)
    {
      const exemplars_encoder = new MetricExemplarV2Encoder();
      for (const exemplars_item of value.exemplars) {
        size += exemplars_encoder.calculateSize(exemplars_item);
      }
    }
    size += 18; // exemplars length prefix (uint16) + count + sum
    {
      const quantiles_encoder = new QuantileValueV2Encoder();
      for (const quantiles_item of value.quantiles) {
        size += quantiles_encoder.calculateSize(quantiles_item);
      }
    }
    size += 2; // quantiles length prefix (uint16)
    return size;
  }
}

export class SummaryPointV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SummaryPointV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 4) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 4, got " + value.tag);
    }
    value.descriptor_id = this.readUint32("big_endian");
    value.start_unix_nano = this.readUint64("big_endian");
    value.ts_unix_nano = this.readUint64("big_endian");
    value.flags = this.readUint32("big_endian");
    value.attributes = [];
    const attributes_length = this.readUint16("big_endian");
    const attributes_length_checked = this.checkItemCount(attributes_length, 24);
    for (let i = 0; i < attributes_length_checked; i++) {
      let attributes__iter: any;
      attributes__iter = {};
      const attributes__iter_key_length = this.readUint8();
      attributes__iter.key = this.decodeText(this.readBytesSlice(attributes__iter_key_length), "utf8", "big_endian");
      const attributes__iter_value_length = this.readUint16("big_endian");
      attributes__iter.value = this.decodeText(this.readBytesSlice(attributes__iter_value_length), "utf8", "big_endian");
      value.attributes.push(attributes__iter);
    }
    value.exemplars = [];
    const exemplars_length = this.readUint16("big_endian");
    const exemplars_length_checked = this.checkItemCount(exemplars_length, 344);
    for (let i = 0; i < exemplars_length_checked; i++) {
      let exemplars__iter: any;
      exemplars__iter = {};
      exemplars__iter.ts_unix_nano = this.readUint64("big_endian");
      exemplars__iter.number = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new IntegerValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'IntegerValueV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new DoubleValueV2Decoder(this.inputBytes, exemplars__iter.number));
          exemplars__iter.number.value = { type: 'DoubleValueV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      exemplars__iter.filtered_attrs = [];
      const exemplars__iter_filtered_attrs_length = this.readUint16("big_endian");
      const exemplars__iter_filtered_attrs_length_checked = this.checkItemCount(exemplars__iter_filtered_attrs_length, 24);
      for (let i = 0; i < exemplars__iter_filtered_attrs_length_checked; i++) {
        let exemplars__iter_filtered_attrs__iter: any;
        exemplars__iter_filtered_attrs__iter = {};
        const exemplars__iter_filtered_attrs__iter_key_length = this.readUint8();
        exemplars__iter_filtered_attrs__iter.key = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_key_length), "utf8", "big_endian");
        const exemplars__iter_filtered_attrs__iter_value_length = this.readUint16("big_endian");
        exemplars__iter_filtered_attrs__iter.value = this.decodeText(this.readBytesSlice(exemplars__iter_filtered_attrs__iter_value_length), "utf8", "big_endian");
        exemplars__iter.filtered_attrs.push(exemplars__iter_filtered_attrs__iter);
      }
      exemplars__iter.trace_id = [];
      for (let i = 0; i < 16; i++) {
        let exemplars__iter_trace_id__iter: any;
        exemplars__iter_trace_id__iter = this.readUint8();
        exemplars__iter.trace_id.push(exemplars__iter_trace_id__iter);
      }
      exemplars__iter.span_id = [];
      for (let i = 0; i < 8; i++) {
        let exemplars__iter_span_id__iter: any;
        exemplars__iter_span_id__iter = this.readUint8();
        exemplars__iter.span_id.push(exemplars__iter_span_id__iter);
      }
      value.exemplars.push(exemplars__iter);
    }
    value.count = this.readUint64("big_endian");
    value.sum = this.readFloat64("big_endian");
    value.quantiles = [];
    const quantiles_length = this.readUint16("big_endian");
    const quantiles_length_checked = this.checkItemCount(quantiles_length, 128);
    for (let i = 0; i < quantiles_length_checked; i++) {
      let quantiles__iter: any;
      quantiles__iter = {};
      quantiles__iter.quantile = this.readFloat64("big_endian");
      quantiles__iter.value = this.readFloat64("big_endian");
      value.quantiles.push(quantiles__iter);
    }
    return value;
  }
}

/**
 * Lossless scalar value union.
 */
export interface MetricNumberV2Input {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 2
   * - IntegerValueV2 (when value === 1)
   * - DoubleValueV2 (when value === 2)
   */
  value: { type: 'IntegerValueV2'; value: IntegerValueV2Input } | { type: 'DoubleValueV2'; value: DoubleValueV2Input };
}

/**
 * Lossless scalar value union.
 */
export interface MetricNumberV2Output {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 2
   * - IntegerValueV2 (when value === 1)
   * - DoubleValueV2 (when value === 2)
   */
  value: { type: 'IntegerValueV2'; value: IntegerValueV2Output } | { type: 'DoubleValueV2'; value: DoubleValueV2Output };
}

export type MetricNumberV2 = MetricNumberV2Output;

/**
 * Variant tags for MetricNumberV2.value
 */
export const enum MetricNumberV2ValueVariant {
  IntegerValueV2 = 'IntegerValueV2',
  DoubleValueV2 = 'DoubleValueV2',
}

export class MetricNumberV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricNumberV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricNumberV2Input): void {
    if (value.value.type === 'IntegerValueV2') {
      const encoder_value = new IntegerValueV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    }
    else if (value.value.type === 'DoubleValueV2') {
      const encoder_value = new DoubleValueV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type: ${(value.value as any).type}`);
    }
  }

  /**
   * Calculate the encoded size of a MetricNumberV2 value.
   */
  calculateSize(value: MetricNumberV2Input): number {
    let size = 0;
    if (value.value.type === 'IntegerValueV2') {
      size += new IntegerValueV2Encoder().calculateSize(value.value.value);
    } else if (value.value.type === 'DoubleValueV2') {
      size += new DoubleValueV2Encoder().calculateSize(value.value.value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type for value: ${(value.value as any).type}`);
    }
    return size;
  }
}

export class MetricNumberV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricNumberV2Output {
    const value: any = {};

    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new IntegerValueV2Decoder(this.inputBytes, value));
        value.value = { type: 'IntegerValueV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new DoubleValueV2Decoder(this.inputBytes, value));
        value.value = { type: 'DoubleValueV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    return value;
  }
}

/**
 * Histogram count union for integer-count and float-count native histograms.
 */
export interface MetricCountV2Input {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 2
   * - IntegerCountV2 (when value === 1)
   * - FloatCountV2 (when value === 2)
   */
  value: { type: 'IntegerCountV2'; value: IntegerCountV2Input } | { type: 'FloatCountV2'; value: FloatCountV2Input };
}

/**
 * Histogram count union for integer-count and float-count native histograms.
 */
export interface MetricCountV2Output {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 2
   * - IntegerCountV2 (when value === 1)
   * - FloatCountV2 (when value === 2)
   */
  value: { type: 'IntegerCountV2'; value: IntegerCountV2Output } | { type: 'FloatCountV2'; value: FloatCountV2Output };
}

export type MetricCountV2 = MetricCountV2Output;

/**
 * Variant tags for MetricCountV2.value
 */
export const enum MetricCountV2ValueVariant {
  IntegerCountV2 = 'IntegerCountV2',
  FloatCountV2 = 'FloatCountV2',
}

export class MetricCountV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricCountV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricCountV2Input): void {
    if (value.value.type === 'IntegerCountV2') {
      const encoder_value = new IntegerCountV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    }
    else if (value.value.type === 'FloatCountV2') {
      const encoder_value = new FloatCountV2Encoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.value.value);
      this.endNested(encoder_value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type: ${(value.value as any).type}`);
    }
  }

  /**
   * Calculate the encoded size of a MetricCountV2 value.
   */
  calculateSize(value: MetricCountV2Input): number {
    let size = 0;
    if (value.value.type === 'IntegerCountV2') {
      size += new IntegerCountV2Encoder().calculateSize(value.value.value);
    } else if (value.value.type === 'FloatCountV2') {
      size += new FloatCountV2Encoder().calculateSize(value.value.value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type for value: ${(value.value as any).type}`);
    }
    return size;
  }
}

export class MetricCountV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricCountV2Output {
    const value: any = {};

    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new IntegerCountV2Decoder(this.inputBytes, value));
        value.value = { type: 'IntegerCountV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new FloatCountV2Decoder(this.inputBytes, value));
        value.value = { type: 'FloatCountV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    return value;
  }
}

/**
 * Signed 64-bit scalar.
 */
export interface IntegerValueV2Input {
  /**
   * 64-bit Signed Integer
   * Fixed-width 64-bit signed integer (-9223372036854775808 to 9223372036854775807). Respects endianness configuration.
   */
  value: bigint;
}

/**
 * Signed 64-bit scalar.
 */
export interface IntegerValueV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Signed Integer
   * Fixed-width 64-bit signed integer (-9223372036854775808 to 9223372036854775807). Respects endianness configuration.
   */
  value: bigint;
}

export type IntegerValueV2 = IntegerValueV2Output;

export class IntegerValueV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: IntegerValueV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: IntegerValueV2Input): void {
    this.writeUint8(1);
    this.writeInt64(value.value, "big_endian");
  }

  /**
   * Calculate the encoded size of a IntegerValueV2 value.
   */
  calculateSize(_value: IntegerValueV2Input): number {
    return 9; // tag (const) + value
  }
}

export class IntegerValueV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): IntegerValueV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 1) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 1, got " + value.tag);
    }
    value.value = this.readInt64("big_endian");
    return value;
  }
}

/**
 * IEEE-754 scalar.
 */
export interface DoubleValueV2Input {
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

/**
 * IEEE-754 scalar.
 */
export interface DoubleValueV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

export type DoubleValueV2 = DoubleValueV2Output;

export class DoubleValueV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DoubleValueV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DoubleValueV2Input): void {
    this.writeUint8(2);
    this.writeFloat64(value.value, "big_endian");
  }

  /**
   * Calculate the encoded size of a DoubleValueV2 value.
   */
  calculateSize(_value: DoubleValueV2Input): number {
    return 9; // tag (const) + value
  }
}

export class DoubleValueV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DoubleValueV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 2) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 2, got " + value.tag);
    }
    value.value = this.readFloat64("big_endian");
    return value;
  }
}

/**
 * Exact non-negative count.
 */
export interface IntegerCountV2Input {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  value: bigint;
}

/**
 * Exact non-negative count.
 */
export interface IntegerCountV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  value: bigint;
}

export type IntegerCountV2 = IntegerCountV2Output;

export class IntegerCountV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: IntegerCountV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: IntegerCountV2Input): void {
    this.writeUint8(1);
    this.writeUint64(value.value, "big_endian");
  }

  /**
   * Calculate the encoded size of a IntegerCountV2 value.
   */
  calculateSize(_value: IntegerCountV2Input): number {
    return 9; // tag (const) + value
  }
}

export class IntegerCountV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): IntegerCountV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 1) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 1, got " + value.tag);
    }
    value.value = this.readUint64("big_endian");
    return value;
  }
}

/**
 * Floating-point count.
 */
export interface FloatCountV2Input {
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

/**
 * Floating-point count.
 */
export interface FloatCountV2Output {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

export type FloatCountV2 = FloatCountV2Output;

export class FloatCountV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: FloatCountV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: FloatCountV2Input): void {
    this.writeUint8(2);
    this.writeFloat64(value.value, "big_endian");
  }

  /**
   * Calculate the encoded size of a FloatCountV2 value.
   */
  calculateSize(_value: FloatCountV2Input): number {
    return 9; // tag (const) + value
  }
}

export class FloatCountV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): FloatCountV2Output {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 2) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 2, got " + value.tag);
    }
    value.value = this.readFloat64("big_endian");
    return value;
  }
}

/**
 * Sparse exponential histogram bucket run. Deltas are signed offsets; counts share one numeric representation.
 */
export interface SparseBucketsV2Input {
  /**
   * 32-bit Signed Integer
   * Fixed-width 32-bit signed integer (-2147483648 to 2147483647). Respects endianness configuration.
   */
  offset: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  deltas: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  counts: MetricCountV2Input[];
}

/**
 * Sparse exponential histogram bucket run. Deltas are signed offsets; counts share one numeric representation.
 */
export interface SparseBucketsV2Output {
  /**
   * 32-bit Signed Integer
   * Fixed-width 32-bit signed integer (-2147483648 to 2147483647). Respects endianness configuration.
   */
  offset: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  deltas: number[];
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  counts: MetricCountV2Output[];
}

export type SparseBucketsV2 = SparseBucketsV2Output;

export class SparseBucketsV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SparseBucketsV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SparseBucketsV2Input): void {
    this.writeInt32(value.offset, "big_endian");
    this.writeLength(value.deltas.length, "uint32", "big_endian");
    for (let value_deltas__iter_index = 0; value_deltas__iter_index < value.deltas.length; value_deltas__iter_index++) {
      const value_deltas__iter = value.deltas[value_deltas__iter_index];
      this.writeInt32(value_deltas__iter, "big_endian");
    }
    this.writeLength(value.counts.length, "uint32", "big_endian");
    for (let value_counts__iter_index = 0; value_counts__iter_index < value.counts.length; value_counts__iter_index++) {
      const value_counts__iter = value.counts[value_counts__iter_index];
      const encoder_value_counts__iter = new MetricCountV2Encoder();
      this.beginNested(encoder_value_counts__iter);
      encoder_value_counts__iter.encodeContent(value_counts__iter);
      this.endNested(encoder_value_counts__iter);
    }
  }

  /**
   * Calculate the encoded size of a SparseBucketsV2 value.
   */
  calculateSize(value: SparseBucketsV2Input): number {
    let size = 0;
    size += 4; // offset
    size += value.deltas.length * 4;
    size += 4; // deltas length prefix (uint32)
    {
      const counts_encoder = new MetricCountV2Encoder();
      for (const counts_item of value.counts) {
        size += counts_encoder.calculateSize(counts_item);
      }
    }
    size += 4; // counts length prefix (uint32)
    return size;
  }
}

export class SparseBucketsV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SparseBucketsV2Output {
    const value: any = {};

    value.offset = this.readInt32("big_endian");
    value.deltas = [];
    const deltas_length = this.readUint32("big_endian");
    const deltas_length_checked = this.checkItemCount(deltas_length, 32);
    for (let i = 0; i < deltas_length_checked; i++) {
      let deltas__iter: any;
      deltas__iter = this.readInt32("big_endian");
      value.deltas.push(deltas__iter);
    }
    value.counts = [];
    const counts_length = this.readUint32("big_endian");
    const counts_length_checked = this.checkItemCount(counts_length, 72);
    for (let i = 0; i < counts_length_checked; i++) {
      let counts__iter: any;
      counts__iter = {};
      {
        const discriminator = this.peekUint8();
        if (discriminator === 1) {
          const decodedValue = this.decodeWith(new IntegerCountV2Decoder(this.inputBytes, counts__iter));
          counts__iter.value = { type: 'IntegerCountV2', value: decodedValue };
        } else if (discriminator === 2) {
          const decodedValue = this.decodeWith(new FloatCountV2Decoder(this.inputBytes, counts__iter));
          counts__iter.value = { type: 'FloatCountV2', value: decodedValue };
        } else {
          throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
        }
      }
      value.counts.push(counts__iter);
    }
    return value;
  }
}

/**
 * One summary quantile.
 */
export interface QuantileValueV2Input {
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  quantile: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

/**
 * One summary quantile.
 */
export interface QuantileValueV2Output {
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  quantile: number;
  /**
   * 64-bit Floating Point
   * IEEE 754 double-precision floating point (64-bit). Provides ~15 decimal digits of precision.
   */
  value: number;
}

export type QuantileValueV2 = QuantileValueV2Output;

export class QuantileValueV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: QuantileValueV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: QuantileValueV2Input): void {
    this.writeFloat64(value.quantile, "big_endian");
    this.writeFloat64(value.value, "big_endian");
  }

  /**
   * Calculate the encoded size of a QuantileValueV2 value.
   */
  calculateSize(_value: QuantileValueV2Input): number {
    return 16; // quantile + value
  }
}

export class QuantileValueV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): QuantileValueV2Output {
    const value: any = {};

    value.quantile = this.readFloat64("big_endian");
    value.value = this.readFloat64("big_endian");
    return value;
  }
}

/**
 * Exemplar attached to a metric point.
 */
export interface MetricExemplarV2Input {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * Lossless scalar value union.
   */
  number: MetricNumberV2Input;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  filtered_attrs: LabelPairInput[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  span_id: number[];
}

/**
 * Exemplar attached to a metric point.
 */
export interface MetricExemplarV2Output {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_unix_nano: bigint;
  /**
   * Lossless scalar value union.
   */
  number: MetricNumberV2Output;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  filtered_attrs: LabelPairOutput[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  span_id: number[];
}

export type MetricExemplarV2 = MetricExemplarV2Output;

export class MetricExemplarV2Encoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MetricExemplarV2Input): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MetricExemplarV2Input): void {
    this.writeUint64(value.ts_unix_nano, "big_endian");
    const encoder_number = new MetricNumberV2Encoder();
    this.beginNested(encoder_number);
    encoder_number.encodeContent(value.number);
    this.endNested(encoder_number);
    this.writeLength(value.filtered_attrs.length, "uint16", "big_endian");
    for (let value_filtered_attrs__iter_index = 0; value_filtered_attrs__iter_index < value.filtered_attrs.length; value_filtered_attrs__iter_index++) {
      const value_filtered_attrs__iter = value.filtered_attrs[value_filtered_attrs__iter_index];
      const encoder_value_filtered_attrs__iter = new LabelPairEncoder();
      this.beginNested(encoder_value_filtered_attrs__iter);
      encoder_value_filtered_attrs__iter.encodeContent(value_filtered_attrs__iter);
      this.endNested(encoder_value_filtered_attrs__iter);
    }
    // Validate fixed-length array
    if (value.trace_id.length !== 16) {
      throw new Error(`Array 'trace_id' must have exactly 16 elements, got ${value.trace_id.length}`);
    }
    for (let value_trace_id__iter_index = 0; value_trace_id__iter_index < value.trace_id.length; value_trace_id__iter_index++) {
      const value_trace_id__iter = value.trace_id[value_trace_id__iter_index];
      this.writeUint8(value_trace_id__iter);
    }
    // Validate fixed-length array
    if (value.span_id.length !== 8) {
      throw new Error(`Array 'span_id' must have exactly 8 elements, got ${value.span_id.length}`);
    }
    for (let value_span_id__iter_index = 0; value_span_id__iter_index < value.span_id.length; value_span_id__iter_index++) {
      const value_span_id__iter = value.span_id[value_span_id__iter_index];
      this.writeUint8(value_span_id__iter);
    }
  }

  /**
   * Calculate the encoded size of a MetricExemplarV2 value.
   */
  calculateSize(value: MetricExemplarV2Input): number {
    let size = 0;
    size += 8; // ts_unix_nano
    size += new MetricNumberV2Encoder().calculateSize(value.number); // number
    {
      const filtered_attrs_encoder = new LabelPairEncoder();
      for (const filtered_attrs_item of value.filtered_attrs) {
        size += filtered_attrs_encoder.calculateSize(filtered_attrs_item);
      }
    }
    size += 2; // filtered_attrs length prefix (uint16)
    size += value.trace_id.length;
    size += value.span_id.length;
    return size;
  }
}

export class MetricExemplarV2Decoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MetricExemplarV2Output {
    const value: any = {};

    value.ts_unix_nano = this.readUint64("big_endian");
    value.number = {};
    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new IntegerValueV2Decoder(this.inputBytes, value.number));
        value.number.value = { type: 'IntegerValueV2', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new DoubleValueV2Decoder(this.inputBytes, value.number));
        value.number.value = { type: 'DoubleValueV2', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    value.filtered_attrs = [];
    const filtered_attrs_length = this.readUint16("big_endian");
    const filtered_attrs_length_checked = this.checkItemCount(filtered_attrs_length, 24);
    for (let i = 0; i < filtered_attrs_length_checked; i++) {
      let filtered_attrs__iter: any;
      filtered_attrs__iter = {};
      const filtered_attrs__iter_key_length = this.readUint8();
      filtered_attrs__iter.key = this.decodeText(this.readBytesSlice(filtered_attrs__iter_key_length), "utf8", "big_endian");
      const filtered_attrs__iter_value_length = this.readUint16("big_endian");
      filtered_attrs__iter.value = this.decodeText(this.readBytesSlice(filtered_attrs__iter_value_length), "utf8", "big_endian");
      value.filtered_attrs.push(filtered_attrs__iter);
    }
    value.trace_id = [];
    for (let i = 0; i < 16; i++) {
      let trace_id__iter: any;
      trace_id__iter = this.readUint8();
      value.trace_id.push(trace_id__iter);
    }
    value.span_id = [];
    for (let i = 0; i < 8; i++) {
      let span_id__iter: any;
      span_id__iter = this.readUint8();
      value.span_id.push(span_id__iter);
    }
    return value;
  }
}

