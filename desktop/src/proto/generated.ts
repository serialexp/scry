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
 * Top-level discriminated union of all query-protocol messages. Peek-discriminated on the message-type byte; each variant struct begins with a const-tagged uint8 that matches the discriminator. Client → server: Request (exactly one). Server → client: SchemaMsg (exactly one), then BatchMsg* , then an optional QueryStats, then EndOfStream OR StreamError (exactly one terminator). QueryStats is non-terminal and sits immediately before EndOfStream so that a client's 'read until terminator' loop keeps its shape; a client that does not know the tag skips the frame and still terminates correctly.
 */
export interface QueryFrameInput {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 25
   * - QueryRequest (when value === 0x01)
   * - LabelNamesRequest (when value === 0x02)
   * - LabelValuesRequest (when value === 0x03)
   * - FleetStatusRequest (when value === 0x04)
   * - IssueListRequest (when value === 0x05)
   * - IssueOccurrencesRequest (when value === 0x06)
   * - DashboardListRequest (when value === 0x07)
   * - DashboardGetRequest (when value === 0x08)
   * - DashboardPutRequest (when value === 0x09)
   * - DashboardDeleteRequest (when value === 0x0A)
   * - SchemaMsg (when value === 0x10)
   * - BatchMsg (when value === 0x11)
   * - ResponseSuperseded (when value === 0x12)
   * - QueryStats (when value === 0x1E)
   * - EndOfStream (when value === 0x1F)
   * - LabelNamesResponse (when value === 0x20)
   * - LabelValuesResponse (when value === 0x21)
   * - FleetStatusResponse (when value === 0x22)
   * - IssueListResponse (when value === 0x23)
   * - IssueOccurrencesResponse (when value === 0x24)
   * - DashboardListResponse (when value === 0x25)
   * - DashboardGetResponse (when value === 0x26)
   * - DashboardPutResponse (when value === 0x27)
   * - DashboardDeleteResponse (when value === 0x28)
   * - StreamError (when value === 0xF0)
   */
  msg: { type: 'QueryRequest'; value: QueryRequestInput } | { type: 'LabelNamesRequest'; value: LabelNamesRequestInput } | { type: 'LabelValuesRequest'; value: LabelValuesRequestInput } | { type: 'FleetStatusRequest'; value: FleetStatusRequestInput } | { type: 'IssueListRequest'; value: IssueListRequestInput } | { type: 'IssueOccurrencesRequest'; value: IssueOccurrencesRequestInput } | { type: 'DashboardListRequest'; value: DashboardListRequestInput } | { type: 'DashboardGetRequest'; value: DashboardGetRequestInput } | { type: 'DashboardPutRequest'; value: DashboardPutRequestInput } | { type: 'DashboardDeleteRequest'; value: DashboardDeleteRequestInput } | { type: 'SchemaMsg'; value: SchemaMsgInput } | { type: 'BatchMsg'; value: BatchMsgInput } | { type: 'ResponseSuperseded'; value: ResponseSupersededInput } | { type: 'QueryStats'; value: QueryStatsInput } | { type: 'EndOfStream'; value: EndOfStreamInput } | { type: 'LabelNamesResponse'; value: LabelNamesResponseInput } | { type: 'LabelValuesResponse'; value: LabelValuesResponseInput } | { type: 'FleetStatusResponse'; value: FleetStatusResponseInput } | { type: 'IssueListResponse'; value: IssueListResponseInput } | { type: 'IssueOccurrencesResponse'; value: IssueOccurrencesResponseInput } | { type: 'DashboardListResponse'; value: DashboardListResponseInput } | { type: 'DashboardGetResponse'; value: DashboardGetResponseInput } | { type: 'DashboardPutResponse'; value: DashboardPutResponseInput } | { type: 'DashboardDeleteResponse'; value: DashboardDeleteResponseInput } | { type: 'StreamError'; value: StreamErrorInput };
}

/**
 * Top-level discriminated union of all query-protocol messages. Peek-discriminated on the message-type byte; each variant struct begins with a const-tagged uint8 that matches the discriminator. Client → server: Request (exactly one). Server → client: SchemaMsg (exactly one), then BatchMsg* , then an optional QueryStats, then EndOfStream OR StreamError (exactly one terminator). QueryStats is non-terminal and sits immediately before EndOfStream so that a client's 'read until terminator' loop keeps its shape; a client that does not know the tag skips the frame and still terminates correctly.
 */
export interface QueryFrameOutput {
  /**
   * Discriminated Union
   * Type that can be one of several variants, chosen based on a discriminator value. Supports peek-based (read ahead) or field-based (reference earlier field) discrimination.
   *
   * @remarks
   *
   * Discriminator: peek uint8
   * Variants: 25
   * - QueryRequest (when value === 0x01)
   * - LabelNamesRequest (when value === 0x02)
   * - LabelValuesRequest (when value === 0x03)
   * - FleetStatusRequest (when value === 0x04)
   * - IssueListRequest (when value === 0x05)
   * - IssueOccurrencesRequest (when value === 0x06)
   * - DashboardListRequest (when value === 0x07)
   * - DashboardGetRequest (when value === 0x08)
   * - DashboardPutRequest (when value === 0x09)
   * - DashboardDeleteRequest (when value === 0x0A)
   * - SchemaMsg (when value === 0x10)
   * - BatchMsg (when value === 0x11)
   * - ResponseSuperseded (when value === 0x12)
   * - QueryStats (when value === 0x1E)
   * - EndOfStream (when value === 0x1F)
   * - LabelNamesResponse (when value === 0x20)
   * - LabelValuesResponse (when value === 0x21)
   * - FleetStatusResponse (when value === 0x22)
   * - IssueListResponse (when value === 0x23)
   * - IssueOccurrencesResponse (when value === 0x24)
   * - DashboardListResponse (when value === 0x25)
   * - DashboardGetResponse (when value === 0x26)
   * - DashboardPutResponse (when value === 0x27)
   * - DashboardDeleteResponse (when value === 0x28)
   * - StreamError (when value === 0xF0)
   */
  msg: { type: 'QueryRequest'; value: QueryRequestOutput } | { type: 'LabelNamesRequest'; value: LabelNamesRequestOutput } | { type: 'LabelValuesRequest'; value: LabelValuesRequestOutput } | { type: 'FleetStatusRequest'; value: FleetStatusRequestOutput } | { type: 'IssueListRequest'; value: IssueListRequestOutput } | { type: 'IssueOccurrencesRequest'; value: IssueOccurrencesRequestOutput } | { type: 'DashboardListRequest'; value: DashboardListRequestOutput } | { type: 'DashboardGetRequest'; value: DashboardGetRequestOutput } | { type: 'DashboardPutRequest'; value: DashboardPutRequestOutput } | { type: 'DashboardDeleteRequest'; value: DashboardDeleteRequestOutput } | { type: 'SchemaMsg'; value: SchemaMsgOutput } | { type: 'BatchMsg'; value: BatchMsgOutput } | { type: 'ResponseSuperseded'; value: ResponseSupersededOutput } | { type: 'QueryStats'; value: QueryStatsOutput } | { type: 'EndOfStream'; value: EndOfStreamOutput } | { type: 'LabelNamesResponse'; value: LabelNamesResponseOutput } | { type: 'LabelValuesResponse'; value: LabelValuesResponseOutput } | { type: 'FleetStatusResponse'; value: FleetStatusResponseOutput } | { type: 'IssueListResponse'; value: IssueListResponseOutput } | { type: 'IssueOccurrencesResponse'; value: IssueOccurrencesResponseOutput } | { type: 'DashboardListResponse'; value: DashboardListResponseOutput } | { type: 'DashboardGetResponse'; value: DashboardGetResponseOutput } | { type: 'DashboardPutResponse'; value: DashboardPutResponseOutput } | { type: 'DashboardDeleteResponse'; value: DashboardDeleteResponseOutput } | { type: 'StreamError'; value: StreamErrorOutput };
}

export type QueryFrame = QueryFrameOutput;

/**
 * Variant tags for QueryFrame.msg
 */
export const enum QueryFrameMsgVariant {
  QueryRequest = 'QueryRequest',
  LabelNamesRequest = 'LabelNamesRequest',
  LabelValuesRequest = 'LabelValuesRequest',
  FleetStatusRequest = 'FleetStatusRequest',
  IssueListRequest = 'IssueListRequest',
  IssueOccurrencesRequest = 'IssueOccurrencesRequest',
  DashboardListRequest = 'DashboardListRequest',
  DashboardGetRequest = 'DashboardGetRequest',
  DashboardPutRequest = 'DashboardPutRequest',
  DashboardDeleteRequest = 'DashboardDeleteRequest',
  SchemaMsg = 'SchemaMsg',
  BatchMsg = 'BatchMsg',
  ResponseSuperseded = 'ResponseSuperseded',
  QueryStats = 'QueryStats',
  EndOfStream = 'EndOfStream',
  LabelNamesResponse = 'LabelNamesResponse',
  LabelValuesResponse = 'LabelValuesResponse',
  FleetStatusResponse = 'FleetStatusResponse',
  IssueListResponse = 'IssueListResponse',
  IssueOccurrencesResponse = 'IssueOccurrencesResponse',
  DashboardListResponse = 'DashboardListResponse',
  DashboardGetResponse = 'DashboardGetResponse',
  DashboardPutResponse = 'DashboardPutResponse',
  DashboardDeleteResponse = 'DashboardDeleteResponse',
  StreamError = 'StreamError',
}

export class QueryFrameEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: QueryFrameInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: QueryFrameInput): void {
    if (value.msg.type === 'QueryRequest') {
      const encoder_value = new QueryRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'LabelNamesRequest') {
      const encoder_value = new LabelNamesRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'LabelValuesRequest') {
      const encoder_value = new LabelValuesRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'FleetStatusRequest') {
      const encoder_value = new FleetStatusRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'IssueListRequest') {
      const encoder_value = new IssueListRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'IssueOccurrencesRequest') {
      const encoder_value = new IssueOccurrencesRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardListRequest') {
      const encoder_value = new DashboardListRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardGetRequest') {
      const encoder_value = new DashboardGetRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardPutRequest') {
      const encoder_value = new DashboardPutRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardDeleteRequest') {
      const encoder_value = new DashboardDeleteRequestEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'SchemaMsg') {
      const encoder_value = new SchemaMsgEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'BatchMsg') {
      const encoder_value = new BatchMsgEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'ResponseSuperseded') {
      const encoder_value = new ResponseSupersededEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'QueryStats') {
      const encoder_value = new QueryStatsEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'EndOfStream') {
      const encoder_value = new EndOfStreamEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'LabelNamesResponse') {
      const encoder_value = new LabelNamesResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'LabelValuesResponse') {
      const encoder_value = new LabelValuesResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'FleetStatusResponse') {
      const encoder_value = new FleetStatusResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'IssueListResponse') {
      const encoder_value = new IssueListResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'IssueOccurrencesResponse') {
      const encoder_value = new IssueOccurrencesResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardListResponse') {
      const encoder_value = new DashboardListResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardGetResponse') {
      const encoder_value = new DashboardGetResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardPutResponse') {
      const encoder_value = new DashboardPutResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'DashboardDeleteResponse') {
      const encoder_value = new DashboardDeleteResponseEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    }
    else if (value.msg.type === 'StreamError') {
      const encoder_value = new StreamErrorEncoder();
      this.beginNested(encoder_value);
      encoder_value.encodeContent(value.msg.value);
      this.endNested(encoder_value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type: ${(value.msg as any).type}`);
    }
  }

  /**
   * Calculate the encoded size of a QueryFrame value.
   */
  calculateSize(value: QueryFrameInput): number {
    let size = 0;
    if (value.msg.type === 'QueryRequest') {
      size += new QueryRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'LabelNamesRequest') {
      size += new LabelNamesRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'LabelValuesRequest') {
      size += new LabelValuesRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'FleetStatusRequest') {
      size += new FleetStatusRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'IssueListRequest') {
      size += new IssueListRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'IssueOccurrencesRequest') {
      size += new IssueOccurrencesRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardListRequest') {
      size += new DashboardListRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardGetRequest') {
      size += new DashboardGetRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardPutRequest') {
      size += new DashboardPutRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardDeleteRequest') {
      size += new DashboardDeleteRequestEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'SchemaMsg') {
      size += new SchemaMsgEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'BatchMsg') {
      size += new BatchMsgEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'ResponseSuperseded') {
      size += new ResponseSupersededEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'QueryStats') {
      size += new QueryStatsEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'EndOfStream') {
      size += new EndOfStreamEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'LabelNamesResponse') {
      size += new LabelNamesResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'LabelValuesResponse') {
      size += new LabelValuesResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'FleetStatusResponse') {
      size += new FleetStatusResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'IssueListResponse') {
      size += new IssueListResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'IssueOccurrencesResponse') {
      size += new IssueOccurrencesResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardListResponse') {
      size += new DashboardListResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardGetResponse') {
      size += new DashboardGetResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardPutResponse') {
      size += new DashboardPutResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'DashboardDeleteResponse') {
      size += new DashboardDeleteResponseEncoder().calculateSize(value.msg.value);
    } else if (value.msg.type === 'StreamError') {
      size += new StreamErrorEncoder().calculateSize(value.msg.value);
    } else {
      throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown variant type for msg: ${(value.msg as any).type}`);
    }
    return size;
  }
}

export class QueryFrameDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): QueryFrameOutput {
    const value: any = {};

    {
      const discriminator = this.peekUint8();
      if (discriminator === 1) {
        const decodedValue = this.decodeWith(new QueryRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'QueryRequest', value: decodedValue };
      } else if (discriminator === 2) {
        const decodedValue = this.decodeWith(new LabelNamesRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'LabelNamesRequest', value: decodedValue };
      } else if (discriminator === 3) {
        const decodedValue = this.decodeWith(new LabelValuesRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'LabelValuesRequest', value: decodedValue };
      } else if (discriminator === 4) {
        const decodedValue = this.decodeWith(new FleetStatusRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'FleetStatusRequest', value: decodedValue };
      } else if (discriminator === 5) {
        const decodedValue = this.decodeWith(new IssueListRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'IssueListRequest', value: decodedValue };
      } else if (discriminator === 6) {
        const decodedValue = this.decodeWith(new IssueOccurrencesRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'IssueOccurrencesRequest', value: decodedValue };
      } else if (discriminator === 7) {
        const decodedValue = this.decodeWith(new DashboardListRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardListRequest', value: decodedValue };
      } else if (discriminator === 8) {
        const decodedValue = this.decodeWith(new DashboardGetRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardGetRequest', value: decodedValue };
      } else if (discriminator === 9) {
        const decodedValue = this.decodeWith(new DashboardPutRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardPutRequest', value: decodedValue };
      } else if (discriminator === 10) {
        const decodedValue = this.decodeWith(new DashboardDeleteRequestDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardDeleteRequest', value: decodedValue };
      } else if (discriminator === 16) {
        const decodedValue = this.decodeWith(new SchemaMsgDecoder(this.inputBytes, value));
        value.msg = { type: 'SchemaMsg', value: decodedValue };
      } else if (discriminator === 17) {
        const decodedValue = this.decodeWith(new BatchMsgDecoder(this.inputBytes, value));
        value.msg = { type: 'BatchMsg', value: decodedValue };
      } else if (discriminator === 18) {
        const decodedValue = this.decodeWith(new ResponseSupersededDecoder(this.inputBytes, value));
        value.msg = { type: 'ResponseSuperseded', value: decodedValue };
      } else if (discriminator === 30) {
        const decodedValue = this.decodeWith(new QueryStatsDecoder(this.inputBytes, value));
        value.msg = { type: 'QueryStats', value: decodedValue };
      } else if (discriminator === 31) {
        const decodedValue = this.decodeWith(new EndOfStreamDecoder(this.inputBytes, value));
        value.msg = { type: 'EndOfStream', value: decodedValue };
      } else if (discriminator === 32) {
        const decodedValue = this.decodeWith(new LabelNamesResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'LabelNamesResponse', value: decodedValue };
      } else if (discriminator === 33) {
        const decodedValue = this.decodeWith(new LabelValuesResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'LabelValuesResponse', value: decodedValue };
      } else if (discriminator === 34) {
        const decodedValue = this.decodeWith(new FleetStatusResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'FleetStatusResponse', value: decodedValue };
      } else if (discriminator === 35) {
        const decodedValue = this.decodeWith(new IssueListResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'IssueListResponse', value: decodedValue };
      } else if (discriminator === 36) {
        const decodedValue = this.decodeWith(new IssueOccurrencesResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'IssueOccurrencesResponse', value: decodedValue };
      } else if (discriminator === 37) {
        const decodedValue = this.decodeWith(new DashboardListResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardListResponse', value: decodedValue };
      } else if (discriminator === 38) {
        const decodedValue = this.decodeWith(new DashboardGetResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardGetResponse', value: decodedValue };
      } else if (discriminator === 39) {
        const decodedValue = this.decodeWith(new DashboardPutResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardPutResponse', value: decodedValue };
      } else if (discriminator === 40) {
        const decodedValue = this.decodeWith(new DashboardDeleteResponseDecoder(this.inputBytes, value));
        value.msg = { type: 'DashboardDeleteResponse', value: decodedValue };
      } else if (discriminator === 240) {
        const decodedValue = this.decodeWith(new StreamErrorDecoder(this.inputBytes, value));
        value.msg = { type: 'StreamError', value: decodedValue };
      } else {
        throw new BinSchemaError(ErrorCode.INVALID_VARIANT, `Unknown discriminator value: ${discriminator}`);
      }
    }
    return value;
  }
}

/**
 * Sent by the client at the start of every query connection. Carries the target signal byte (1 = metrics, 2 = logs, 3 = traces, 4 = profiles — values match scry_proto::constants::Signal), the AND'd matcher set + time bounds (the postings preselect), optional SQL against the registered table for that signal, an optional row limit, an optional caller-supplied tracing correlation id, and an optional trace_id (16 raw bytes; empty = absent) for the traces signal's by-id lookup, and an optional body_contains substring (empty = absent) for the logs signal's full-text search, and a `live` flag (0/1) requesting the merged history+live view (D-054): when 1 and signal = logs the server unions the stored blocks with the still-in-flight records fanned in from the ingesters, deduplicated across the block-commit seam by WAL-segment watermark. `live` requires Valkey for ingester discovery — the server fails with QUERY_ERR_LIVE_UNAVAILABLE if it has none. `live` is ignored for non-logs signals in v1. A `with_labels` flag (0/1) requesting the opt-in fingerprint→label join for the metrics signal: when 1 and signal = metrics the server appends a synthesised `labels` Map<Utf8,Utf8> column to the result rows (each series' resolved labels, inverted from the postings sidecars), so a series can be named by its labels instead of its opaque fingerprint. Off by default so fingerprint-only metrics queries stay cheap; materialised only when the projection actually selects `labels`. Ignored for non-metrics signals (logs already carry a `labels` column unconditionally). Receiver fails with QUERY_ERR_BAD_REQUEST if `signal` is 0 or names an unimplemented signal. NOTE: 'optional' fields would be the natural shape here, but as of binschema 0.5.x the Rust generator emits NotImplemented when 'optional' appears inside a discriminated_union variant (works fine in plain structs — see ingest's Span.parent_span_id). We model each optional with an explicit '*_present: uint8' companion (0 = absent, 1 = present); when absent the value field is still serialised but should be ignored by the receiver. Switch back to 'optional' once binschema gains support.
 */
export interface QueryRequestInput {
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
  matchers: MatcherInput[];
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_min_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_max_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  sql: string;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  limit: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint16
   */
  request_id: string;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body_contains: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  live: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  with_labels: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
}

/**
 * Sent by the client at the start of every query connection. Carries the target signal byte (1 = metrics, 2 = logs, 3 = traces, 4 = profiles — values match scry_proto::constants::Signal), the AND'd matcher set + time bounds (the postings preselect), optional SQL against the registered table for that signal, an optional row limit, an optional caller-supplied tracing correlation id, and an optional trace_id (16 raw bytes; empty = absent) for the traces signal's by-id lookup, and an optional body_contains substring (empty = absent) for the logs signal's full-text search, and a `live` flag (0/1) requesting the merged history+live view (D-054): when 1 and signal = logs the server unions the stored blocks with the still-in-flight records fanned in from the ingesters, deduplicated across the block-commit seam by WAL-segment watermark. `live` requires Valkey for ingester discovery — the server fails with QUERY_ERR_LIVE_UNAVAILABLE if it has none. `live` is ignored for non-logs signals in v1. A `with_labels` flag (0/1) requesting the opt-in fingerprint→label join for the metrics signal: when 1 and signal = metrics the server appends a synthesised `labels` Map<Utf8,Utf8> column to the result rows (each series' resolved labels, inverted from the postings sidecars), so a series can be named by its labels instead of its opaque fingerprint. Off by default so fingerprint-only metrics queries stay cheap; materialised only when the projection actually selects `labels`. Ignored for non-metrics signals (logs already carry a `labels` column unconditionally). Receiver fails with QUERY_ERR_BAD_REQUEST if `signal` is 0 or names an unimplemented signal. NOTE: 'optional' fields would be the natural shape here, but as of binschema 0.5.x the Rust generator emits NotImplemented when 'optional' appears inside a discriminated_union variant (works fine in plain structs — see ingest's Span.parent_span_id). We model each optional with an explicit '*_present: uint8' companion (0 = absent, 1 = present); when absent the value field is still serialised but should be ignored by the receiver. Switch back to 'optional' once binschema gains support.
 */
export interface QueryRequestOutput {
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
  matchers: MatcherOutput[];
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_min_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_max_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  sql: string;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  limit: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint16
   */
  request_id: string;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  trace_id: number[];
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  body_contains: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  live: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  with_labels: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
}

export type QueryRequest = QueryRequestOutput;

export class QueryRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: QueryRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: QueryRequestInput): void {
    this.writeUint8(1);
    this.writeUint8(value.signal);
    this.writeLength(value.matchers.length, "uint16", "big_endian");
    for (let value_matchers__iter_index = 0; value_matchers__iter_index < value.matchers.length; value_matchers__iter_index++) {
      const value_matchers__iter = value.matchers[value_matchers__iter_index];
      const encoder_value_matchers__iter = new MatcherEncoder();
      this.beginNested(encoder_value_matchers__iter);
      encoder_value_matchers__iter.encodeContent(value_matchers__iter);
      this.endNested(encoder_value_matchers__iter);
    }
    this.writeUint8(value.ts_min_present);
    this.writeUint64(value.ts_min, "big_endian");
    this.writeUint8(value.ts_max_present);
    this.writeUint64(value.ts_max, "big_endian");
    const value_sql_bytes = new globalThis.TextEncoder().encode(value.sql);
    this.writeLength(value_sql_bytes.length, "uint32", "big_endian");
    for (const byte of value_sql_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint64(value.limit, "big_endian");
    const value_request_id_bytes = Array.from(value.request_id, c => c.charCodeAt(0));
    this.writeLength(value_request_id_bytes.length, "uint16", "big_endian");
    for (const byte of value_request_id_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.trace_id.length, "uint16", "big_endian");
    for (let value_trace_id__iter_index = 0; value_trace_id__iter_index < value.trace_id.length; value_trace_id__iter_index++) {
      const value_trace_id__iter = value.trace_id[value_trace_id__iter_index];
      this.writeUint8(value_trace_id__iter);
    }
    const value_body_contains_bytes = new globalThis.TextEncoder().encode(value.body_contains);
    this.writeLength(value_body_contains_bytes.length, "uint32", "big_endian");
    for (const byte of value_body_contains_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint8(value.live);
    this.writeUint8(value.with_labels);
    this.writeUint32(value.capabilities, "big_endian");
  }

  /**
   * Calculate the encoded size of a QueryRequest value.
   */
  calculateSize(value: QueryRequestInput): number {
    let size = 0;
    size += 2; // tag (const) + signal
    {
      const matchers_encoder = new MatcherEncoder();
      for (const matchers_item of value.matchers) {
        size += matchers_encoder.calculateSize(matchers_item);
      }
    }
    size += 20; // matchers length prefix (uint16) + ts_min_present + ts_min + ts_max_present + ts_max
    size += new globalThis.TextEncoder().encode(value.sql).length;
    size += 12; // sql length prefix (uint32) + limit
    size += value.request_id.length;
    size += 2; // request_id length prefix (uint16)
    size += value.trace_id.length;
    size += 2; // trace_id length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.body_contains).length;
    size += 10; // body_contains length prefix (uint32) + live + with_labels + capabilities
    return size;
  }
}

export class QueryRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): QueryRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 1) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 1, got " + value.tag);
    }
    value.signal = this.readUint8();
    value.matchers = [];
    const matchers_length = this.readUint16("big_endian");
    const matchers_length_checked = this.checkItemCount(matchers_length, 32);
    for (let i = 0; i < matchers_length_checked; i++) {
      let matchers__iter: any;
      matchers__iter = {};
      const matchers__iter_name_length = this.readUint16("big_endian");
      matchers__iter.name = this.decodeText(this.readBytesSlice(matchers__iter_name_length), "utf8", "big_endian");
      const matchers__iter_value_length = this.readUint16("big_endian");
      matchers__iter.value = this.decodeText(this.readBytesSlice(matchers__iter_value_length), "utf8", "big_endian");
      value.matchers.push(matchers__iter);
    }
    value.ts_min_present = this.readUint8();
    value.ts_min = this.readUint64("big_endian");
    value.ts_max_present = this.readUint8();
    value.ts_max = this.readUint64("big_endian");
    const sql_length = this.readUint32("big_endian");
    value.sql = this.decodeText(this.readBytesSlice(sql_length), "utf8", "big_endian");
    value.limit = this.readUint64("big_endian");
    const request_id_length = this.readUint16("big_endian");
    value.request_id = this.decodeText(this.readBytesSlice(request_id_length), "ascii", "big_endian");
    value.trace_id = [];
    const trace_id_length = this.readUint16("big_endian");
    const trace_id_length_checked = this.checkItemCount(trace_id_length, 8);
    for (let i = 0; i < trace_id_length_checked; i++) {
      let trace_id__iter: any;
      trace_id__iter = this.readUint8();
      value.trace_id.push(trace_id__iter);
    }
    const body_contains_length = this.readUint32("big_endian");
    value.body_contains = this.decodeText(this.readBytesSlice(body_contains_length), "utf8", "big_endian");
    value.live = this.readUint8();
    value.with_labels = this.readUint8();
    value.capabilities = this.readUint32("big_endian");
    return value;
  }
}

/**
 * One equality label matcher (name = value). The matcher set is AND'd on the server before postings resolve.
 */
export interface MatcherInput {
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
  value: string;
}

/**
 * One equality label matcher (name = value). The matcher set is AND'd on the server before postings resolve.
 */
export interface MatcherOutput {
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
  value: string;
}

export type Matcher = MatcherOutput;

export class MatcherEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: MatcherInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: MatcherInput): void {
    const value_name_bytes = new globalThis.TextEncoder().encode(value.name);
    this.writeLength(value_name_bytes.length, "uint16", "big_endian");
    for (const byte of value_name_bytes) {
      this.writeUint8(byte);
    }
    const value_value_bytes = new globalThis.TextEncoder().encode(value.value);
    this.writeLength(value_value_bytes.length, "uint16", "big_endian");
    for (const byte of value_value_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a Matcher value.
   */
  calculateSize(value: MatcherInput): number {
    let size = 0;
    size += new globalThis.TextEncoder().encode(value.name).length;
    size += 2; // name length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.value).length;
    size += 2; // value length prefix (uint16)
    return size;
  }
}

export class MatcherDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): MatcherOutput {
    const value: any = {};

    const name_length = this.readUint16("big_endian");
    value.name = this.decodeText(this.readBytesSlice(name_length), "utf8", "big_endian");
    const value_length = this.readUint16("big_endian");
    value.value = this.decodeText(this.readBytesSlice(value_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Client → server. Metadata request for label DISCOVERABILITY, not data: 'what label names can I match on?' Queryd answers from its process-wide bounded suggestion view (D-069): it warms candidate blocks overlapping [ts_min, ts_max], merges what it learns with labels retained from other ranges, and may therefore return useful suggestions outside the requested window. The one-shot local CLI retains exact range semantics. Time bounds use the same `*_present: uint8` convention as QueryRequest. The server replies with exactly one LabelNamesResponse and closes, or a StreamError.
 */
export interface LabelNamesRequestInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_min_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_max_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
}

/**
 * Client → server. Metadata request for label DISCOVERABILITY, not data: 'what label names can I match on?' Queryd answers from its process-wide bounded suggestion view (D-069): it warms candidate blocks overlapping [ts_min, ts_max], merges what it learns with labels retained from other ranges, and may therefore return useful suggestions outside the requested window. The one-shot local CLI retains exact range semantics. Time bounds use the same `*_present: uint8` convention as QueryRequest. The server replies with exactly one LabelNamesResponse and closes, or a StreamError.
 */
export interface LabelNamesRequestOutput {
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
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_min_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_max_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
}

export type LabelNamesRequest = LabelNamesRequestOutput;

export class LabelNamesRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LabelNamesRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LabelNamesRequestInput): void {
    this.writeUint8(2);
    this.writeUint8(value.signal);
    this.writeUint8(value.ts_min_present);
    this.writeUint64(value.ts_min, "big_endian");
    this.writeUint8(value.ts_max_present);
    this.writeUint64(value.ts_max, "big_endian");
    this.writeUint32(value.capabilities, "big_endian");
  }

  /**
   * Calculate the encoded size of a LabelNamesRequest value.
   */
  calculateSize(_value: LabelNamesRequestInput): number {
    return 24; // tag (const) + signal + ts_min_present + ts_min + ts_max_present + ts_max + capabilities
  }
}

export class LabelNamesRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LabelNamesRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 2) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 2, got " + value.tag);
    }
    value.signal = this.readUint8();
    value.ts_min_present = this.readUint8();
    value.ts_min = this.readUint64("big_endian");
    value.ts_max_present = this.readUint8();
    value.ts_max = this.readUint64("big_endian");
    value.capabilities = this.readUint32("big_endian");
    return value;
  }
}

/**
 * Client → server. Metadata suggestion request: 'what known values does label `label_name` take?' Queryd uses the same process-wide, range-expanding semantics as LabelNamesRequest and returns a bounded deterministic set (ordinary labels 1,000 by default; metrics `__name__` 10,000). Suggestions may come from another previously warmed range. The server replies with exactly one LabelValuesResponse and closes, or a StreamError.
 */
export interface LabelValuesRequestInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  signal: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  label_name: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_min_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_max_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
}

/**
 * Client → server. Metadata suggestion request: 'what known values does label `label_name` take?' Queryd uses the same process-wide, range-expanding semantics as LabelNamesRequest and returns a bounded deterministic set (ordinary labels 1,000 by default; metrics `__name__` 10,000). Suggestions may come from another previously warmed range. The server replies with exactly one LabelValuesResponse and closes, or a StreamError.
 */
export interface LabelValuesRequestOutput {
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
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  label_name: string;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_min_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_min: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ts_max_present: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  ts_max: bigint;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  capabilities: number;
}

export type LabelValuesRequest = LabelValuesRequestOutput;

export class LabelValuesRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LabelValuesRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LabelValuesRequestInput): void {
    this.writeUint8(3);
    this.writeUint8(value.signal);
    const value_label_name_bytes = new globalThis.TextEncoder().encode(value.label_name);
    this.writeLength(value_label_name_bytes.length, "uint16", "big_endian");
    for (const byte of value_label_name_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint8(value.ts_min_present);
    this.writeUint64(value.ts_min, "big_endian");
    this.writeUint8(value.ts_max_present);
    this.writeUint64(value.ts_max, "big_endian");
    this.writeUint32(value.capabilities, "big_endian");
  }

  /**
   * Calculate the encoded size of a LabelValuesRequest value.
   */
  calculateSize(value: LabelValuesRequestInput): number {
    let size = 0;
    size += 2; // tag (const) + signal
    size += new globalThis.TextEncoder().encode(value.label_name).length;
    size += 24; // label_name length prefix (uint16) + ts_min_present + ts_min + ts_max_present + ts_max + capabilities
    return size;
  }
}

export class LabelValuesRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LabelValuesRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 3) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 3, got " + value.tag);
    }
    value.signal = this.readUint8();
    const label_name_length = this.readUint16("big_endian");
    value.label_name = this.decodeText(this.readBytesSlice(label_name_length), "utf8", "big_endian");
    value.ts_min_present = this.readUint8();
    value.ts_min = this.readUint64("big_endian");
    value.ts_max_present = this.readUint8();
    value.ts_max = this.readUint64("big_endian");
    value.capabilities = this.readUint32("big_endian");
    return value;
  }
}

/**
 * Server → client. The distinct, sorted label names for a LabelNamesRequest. One frame, terminal — the connection closes after it. `names` is deduplicated and lexicographically sorted across all candidate blocks.
 */
export interface LabelNamesResponseInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  names: string[];
}

/**
 * Server → client. The distinct, sorted label names for a LabelNamesRequest. One frame, terminal — the connection closes after it. `names` is deduplicated and lexicographically sorted across all candidate blocks.
 */
export interface LabelNamesResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  names: string[];
}

export type LabelNamesResponse = LabelNamesResponseOutput;

export class LabelNamesResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LabelNamesResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LabelNamesResponseInput): void {
    this.writeUint8(32);
    this.writeLength(value.names.length, "uint32", "big_endian");
    for (let value_names__iter_index = 0; value_names__iter_index < value.names.length; value_names__iter_index++) {
      const value_names__iter = value.names[value_names__iter_index];
      const value_names__iter_bytes = new globalThis.TextEncoder().encode(value_names__iter);
      this.writeLength(value_names__iter_bytes.length, "uint16", "big_endian");
      for (const byte of value_names__iter_bytes) {
        this.writeUint8(byte);
      }
    }
  }

  /**
   * Calculate the encoded size of a LabelNamesResponse value.
   */
  calculateSize(value: LabelNamesResponseInput): number {
    let size = 0;
    size += 1; // tag (const)
    {
      for (const names_item of value.names) {
        size += new globalThis.TextEncoder().encode(names_item).length;
        size += 2; // names_item length prefix (uint16)
      }
    }
    size += 4; // names length prefix (uint32)
    return size;
  }
}

export class LabelNamesResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LabelNamesResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 32) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 32, got " + value.tag);
    }
    value.names = [];
    const names_length = this.readUint32("big_endian");
    const names_length_checked = this.checkItemCount(names_length, 16);
    for (let i = 0; i < names_length_checked; i++) {
      let names__iter: any;
      const names__iter_length = this.readUint16("big_endian");
      names__iter = this.decodeText(this.readBytesSlice(names__iter_length), "utf8", "big_endian");
      value.names.push(names__iter);
    }
    return value;
  }
}

/**
 * Server → client. The distinct, sorted values for a LabelValuesRequest. One frame, terminal — the connection closes after it.
 */
export interface LabelValuesResponseInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  values: string[];
}

/**
 * Server → client. The distinct, sorted values for a LabelValuesRequest. One frame, terminal — the connection closes after it.
 */
export interface LabelValuesResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  values: string[];
}

export type LabelValuesResponse = LabelValuesResponseOutput;

export class LabelValuesResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LabelValuesResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LabelValuesResponseInput): void {
    this.writeUint8(33);
    this.writeLength(value.values.length, "uint32", "big_endian");
    for (let value_values__iter_index = 0; value_values__iter_index < value.values.length; value_values__iter_index++) {
      const value_values__iter = value.values[value_values__iter_index];
      const value_values__iter_bytes = new globalThis.TextEncoder().encode(value_values__iter);
      this.writeLength(value_values__iter_bytes.length, "uint16", "big_endian");
      for (const byte of value_values__iter_bytes) {
        this.writeUint8(byte);
      }
    }
  }

  /**
   * Calculate the encoded size of a LabelValuesResponse value.
   */
  calculateSize(value: LabelValuesResponseInput): number {
    let size = 0;
    size += 1; // tag (const)
    {
      for (const values_item of value.values) {
        size += new globalThis.TextEncoder().encode(values_item).length;
        size += 2; // values_item length prefix (uint16)
      }
    }
    size += 4; // values length prefix (uint32)
    return size;
  }
}

export class LabelValuesResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LabelValuesResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 33) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 33, got " + value.tag);
    }
    value.values = [];
    const values_length = this.readUint32("big_endian");
    const values_length_checked = this.checkItemCount(values_length, 16);
    for (let i = 0; i < values_length_checked; i++) {
      let values__iter: any;
      const values__iter_length = this.readUint16("big_endian");
      values__iter = this.decodeText(this.readBytesSlice(values__iter_length), "utf8", "big_endian");
      value.values.push(values__iter);
    }
    return value;
  }
}

/**
 * Client → server. Requests the complete live fleet snapshot currently registered in the query daemon's Valkey. The request has no fields. A Valkey-connected daemon replies with one FleetStatusResponse and closes; a daemon without fleet discovery replies with QUERY_ERR_FLEET_UNAVAILABLE.
 */
export interface FleetStatusRequestInput {
}

/**
 * Client → server. Requests the complete live fleet snapshot currently registered in the query daemon's Valkey. The request has no fields. A Valkey-connected daemon replies with one FleetStatusResponse and closes; a daemon without fleet discovery replies with QUERY_ERR_FLEET_UNAVAILABLE.
 */
export interface FleetStatusRequestOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
}

export type FleetStatusRequest = FleetStatusRequestOutput;

export class FleetStatusRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: FleetStatusRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: FleetStatusRequestInput): void {
    this.writeUint8(4);
  }

  /**
   * Calculate the encoded size of a FleetStatusRequest value.
   */
  calculateSize(_value: FleetStatusRequestInput): number {
    return 1; // tag (const)
  }
}

export class FleetStatusRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): FleetStatusRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 4) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 4, got " + value.tag);
    }
    return value;
  }
}

/**
 * Server → client. One terminal response containing the valid live StatusSnapshot JSON documents discovered from Valkey. Records are canonical JSON strings so the query protocol remains independent of role-specific status payload evolution.
 */
export interface FleetStatusResponseInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  instances_json: string[];
}

/**
 * Server → client. One terminal response containing the valid live StatusSnapshot JSON documents discovered from Valkey. Records are canonical JSON strings so the query protocol remains independent of role-specific status payload evolution.
 */
export interface FleetStatusResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  instances_json: string[];
}

export type FleetStatusResponse = FleetStatusResponseOutput;

export class FleetStatusResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: FleetStatusResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: FleetStatusResponseInput): void {
    this.writeUint8(34);
    this.writeLength(value.instances_json.length, "uint32", "big_endian");
    for (let value_instances_json__iter_index = 0; value_instances_json__iter_index < value.instances_json.length; value_instances_json__iter_index++) {
      const value_instances_json__iter = value.instances_json[value_instances_json__iter_index];
      const value_instances_json__iter_bytes = new globalThis.TextEncoder().encode(value_instances_json__iter);
      this.writeLength(value_instances_json__iter_bytes.length, "uint32", "big_endian");
      for (const byte of value_instances_json__iter_bytes) {
        this.writeUint8(byte);
      }
    }
  }

  /**
   * Calculate the encoded size of a FleetStatusResponse value.
   */
  calculateSize(value: FleetStatusResponseInput): number {
    let size = 0;
    size += 1; // tag (const)
    {
      for (const instances_json_item of value.instances_json) {
        size += new globalThis.TextEncoder().encode(instances_json_item).length;
        size += 4; // instances_json_item length prefix (uint32)
      }
    }
    size += 4; // instances_json length prefix (uint32)
    return size;
  }
}

export class FleetStatusResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): FleetStatusResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 34) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 34, got " + value.tag);
    }
    value.instances_json = [];
    const instances_json_length = this.readUint32("big_endian");
    const instances_json_length_checked = this.checkItemCount(instances_json_length, 32);
    for (let i = 0; i < instances_json_length_checked; i++) {
      let instances_json__iter: any;
      const instances_json__iter_length = this.readUint32("big_endian");
      instances_json__iter = this.decodeText(this.readBytesSlice(instances_json__iter_length), "utf8", "big_endian");
      value.instances_json.push(instances_json__iter);
    }
    return value;
  }
}

/**
 * Client → server. Requests error issues from the errors.sqlite projection. A daemon with a configured errors database replies with one IssueListResponse and closes; a daemon without one replies with QUERY_ERR_ISSUES_UNAVAILABLE.
 */
export interface IssueListRequestInput {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  limit: number;
}

/**
 * Client → server. Requests error issues from the errors.sqlite projection. A daemon with a configured errors database replies with one IssueListResponse and closes; a daemon without one replies with QUERY_ERR_ISSUES_UNAVAILABLE.
 */
export interface IssueListRequestOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  limit: number;
}

export type IssueListRequest = IssueListRequestOutput;

export class IssueListRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: IssueListRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: IssueListRequestInput): void {
    this.writeUint8(5);
    this.writeUint32(value.limit, "big_endian");
  }

  /**
   * Calculate the encoded size of a IssueListRequest value.
   */
  calculateSize(_value: IssueListRequestInput): number {
    return 5; // tag (const) + limit
  }
}

export class IssueListRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): IssueListRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 5) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 5, got " + value.tag);
    }
    value.limit = this.readUint32("big_endian");
    return value;
  }
}

/**
 * Server → client. One terminal response containing error issue summaries as JSON strings, ordered by last_seen descending. Records are canonical JSON so the protocol stays independent of the issue schema evolution.
 */
export interface IssueListResponseInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  issues_json: string[];
}

/**
 * Server → client. One terminal response containing error issue summaries as JSON strings, ordered by last_seen descending. Records are canonical JSON so the protocol stays independent of the issue schema evolution.
 */
export interface IssueListResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  issues_json: string[];
}

export type IssueListResponse = IssueListResponseOutput;

export class IssueListResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: IssueListResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: IssueListResponseInput): void {
    this.writeUint8(35);
    this.writeLength(value.issues_json.length, "uint32", "big_endian");
    for (let value_issues_json__iter_index = 0; value_issues_json__iter_index < value.issues_json.length; value_issues_json__iter_index++) {
      const value_issues_json__iter = value.issues_json[value_issues_json__iter_index];
      const value_issues_json__iter_bytes = new globalThis.TextEncoder().encode(value_issues_json__iter);
      this.writeLength(value_issues_json__iter_bytes.length, "uint32", "big_endian");
      for (const byte of value_issues_json__iter_bytes) {
        this.writeUint8(byte);
      }
    }
  }

  /**
   * Calculate the encoded size of a IssueListResponse value.
   */
  calculateSize(value: IssueListResponseInput): number {
    let size = 0;
    size += 1; // tag (const)
    {
      for (const issues_json_item of value.issues_json) {
        size += new globalThis.TextEncoder().encode(issues_json_item).length;
        size += 4; // issues_json_item length prefix (uint32)
      }
    }
    size += 4; // issues_json length prefix (uint32)
    return size;
  }
}

export class IssueListResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): IssueListResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 35) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 35, got " + value.tag);
    }
    value.issues_json = [];
    const issues_json_length = this.readUint32("big_endian");
    const issues_json_length_checked = this.checkItemCount(issues_json_length, 32);
    for (let i = 0; i < issues_json_length_checked; i++) {
      let issues_json__iter: any;
      const issues_json__iter_length = this.readUint32("big_endian");
      issues_json__iter = this.decodeText(this.readBytesSlice(issues_json__iter_length), "utf8", "big_endian");
      value.issues_json.push(issues_json__iter);
    }
    return value;
  }
}

/**
 * Client → server. Requests occurrences for a specific error issue. The issue_id is the raw 16-byte UUID. A daemon with a configured errors database replies with one IssueOccurrencesResponse; a daemon without one replies with QUERY_ERR_ISSUES_UNAVAILABLE.
 */
export interface IssueOccurrencesRequestInput {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  issue_id: number[];
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  limit: number;
}

/**
 * Client → server. Requests occurrences for a specific error issue. The issue_id is the raw 16-byte UUID. A daemon with a configured errors database replies with one IssueOccurrencesResponse; a daemon without one replies with QUERY_ERR_ISSUES_UNAVAILABLE.
 */
export interface IssueOccurrencesRequestOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  issue_id: number[];
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  limit: number;
}

export type IssueOccurrencesRequest = IssueOccurrencesRequestOutput;

export class IssueOccurrencesRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: IssueOccurrencesRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: IssueOccurrencesRequestInput): void {
    this.writeUint8(6);
    this.writeLength(value.issue_id.length, "uint16", "big_endian");
    for (let value_issue_id__iter_index = 0; value_issue_id__iter_index < value.issue_id.length; value_issue_id__iter_index++) {
      const value_issue_id__iter = value.issue_id[value_issue_id__iter_index];
      this.writeUint8(value_issue_id__iter);
    }
    this.writeUint32(value.limit, "big_endian");
  }

  /**
   * Calculate the encoded size of a IssueOccurrencesRequest value.
   */
  calculateSize(value: IssueOccurrencesRequestInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += value.issue_id.length;
    size += 6; // issue_id length prefix (uint16) + limit
    return size;
  }
}

export class IssueOccurrencesRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): IssueOccurrencesRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 6) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 6, got " + value.tag);
    }
    value.issue_id = [];
    const issue_id_length = this.readUint16("big_endian");
    const issue_id_length_checked = this.checkItemCount(issue_id_length, 8);
    for (let i = 0; i < issue_id_length_checked; i++) {
      let issue_id__iter: any;
      issue_id__iter = this.readUint8();
      value.issue_id.push(issue_id__iter);
    }
    value.limit = this.readUint32("big_endian");
    return value;
  }
}

/**
 * Server → client. One terminal response containing the issue metadata as a JSON string followed by occurrence summaries as JSON strings, ordered by occurred_at descending. issue_json is the IssueSummary JSON (empty string if the issue was not found); occurrences_json contains OccurrenceSummary JSONs.
 */
export interface IssueOccurrencesResponseInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  issue_json: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  occurrences_json: string[];
}

/**
 * Server → client. One terminal response containing the issue metadata as a JSON string followed by occurrence summaries as JSON strings, ordered by occurred_at descending. issue_json is the IssueSummary JSON (empty string if the issue was not found); occurrences_json contains OccurrenceSummary JSONs.
 */
export interface IssueOccurrencesResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  issue_json: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  occurrences_json: string[];
}

export type IssueOccurrencesResponse = IssueOccurrencesResponseOutput;

export class IssueOccurrencesResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: IssueOccurrencesResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: IssueOccurrencesResponseInput): void {
    this.writeUint8(36);
    const value_issue_json_bytes = new globalThis.TextEncoder().encode(value.issue_json);
    this.writeLength(value_issue_json_bytes.length, "uint32", "big_endian");
    for (const byte of value_issue_json_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.occurrences_json.length, "uint32", "big_endian");
    for (let value_occurrences_json__iter_index = 0; value_occurrences_json__iter_index < value.occurrences_json.length; value_occurrences_json__iter_index++) {
      const value_occurrences_json__iter = value.occurrences_json[value_occurrences_json__iter_index];
      const value_occurrences_json__iter_bytes = new globalThis.TextEncoder().encode(value_occurrences_json__iter);
      this.writeLength(value_occurrences_json__iter_bytes.length, "uint32", "big_endian");
      for (const byte of value_occurrences_json__iter_bytes) {
        this.writeUint8(byte);
      }
    }
  }

  /**
   * Calculate the encoded size of a IssueOccurrencesResponse value.
   */
  calculateSize(value: IssueOccurrencesResponseInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += new globalThis.TextEncoder().encode(value.issue_json).length;
    size += 4; // issue_json length prefix (uint32)
    {
      for (const occurrences_json_item of value.occurrences_json) {
        size += new globalThis.TextEncoder().encode(occurrences_json_item).length;
        size += 4; // occurrences_json_item length prefix (uint32)
      }
    }
    size += 4; // occurrences_json length prefix (uint32)
    return size;
  }
}

export class IssueOccurrencesResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): IssueOccurrencesResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 36) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 36, got " + value.tag);
    }
    const issue_json_length = this.readUint32("big_endian");
    value.issue_json = this.decodeText(this.readBytesSlice(issue_json_length), "utf8", "big_endian");
    value.occurrences_json = [];
    const occurrences_json_length = this.readUint32("big_endian");
    const occurrences_json_length_checked = this.checkItemCount(occurrences_json_length, 32);
    for (let i = 0; i < occurrences_json_length_checked; i++) {
      let occurrences_json__iter: any;
      const occurrences_json__iter_length = this.readUint32("big_endian");
      occurrences_json__iter = this.decodeText(this.readBytesSlice(occurrences_json__iter_length), "utf8", "big_endian");
      value.occurrences_json.push(occurrences_json__iter);
    }
    return value;
  }
}

/**
 * Client → server. Requests the index of saved dashboards persisted in object storage under _scry/dashboards/v1/. Set force_refresh = 1 to bypass the short sync TTL and reconcile against the bucket immediately.
 */
export interface DashboardListRequestInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  force_refresh: number;
}

/**
 * Client → server. Requests the index of saved dashboards persisted in object storage under _scry/dashboards/v1/. Set force_refresh = 1 to bypass the short sync TTL and reconcile against the bucket immediately.
 */
export interface DashboardListRequestOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  force_refresh: number;
}

export type DashboardListRequest = DashboardListRequestOutput;

export class DashboardListRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardListRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardListRequestInput): void {
    this.writeUint8(7);
    this.writeUint8(value.force_refresh);
  }

  /**
   * Calculate the encoded size of a DashboardListRequest value.
   */
  calculateSize(_value: DashboardListRequestInput): number {
    return 2; // tag (const) + force_refresh
  }
}

export class DashboardListRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardListRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 7) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 7, got " + value.tag);
    }
    value.force_refresh = this.readUint8();
    return value;
  }
}

/**
 * Server → client. One terminal response containing DashboardSummary JSON strings ordered by folder, name, id.
 */
export interface DashboardListResponseInput {
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  dashboards_json: string[];
}

/**
 * Server → client. One terminal response containing DashboardSummary JSON strings ordered by folder, name, id.
 */
export interface DashboardListResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint32
   */
  dashboards_json: string[];
}

export type DashboardListResponse = DashboardListResponseOutput;

export class DashboardListResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardListResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardListResponseInput): void {
    this.writeUint8(37);
    this.writeLength(value.dashboards_json.length, "uint32", "big_endian");
    for (let value_dashboards_json__iter_index = 0; value_dashboards_json__iter_index < value.dashboards_json.length; value_dashboards_json__iter_index++) {
      const value_dashboards_json__iter = value.dashboards_json[value_dashboards_json__iter_index];
      const value_dashboards_json__iter_bytes = new globalThis.TextEncoder().encode(value_dashboards_json__iter);
      this.writeLength(value_dashboards_json__iter_bytes.length, "uint32", "big_endian");
      for (const byte of value_dashboards_json__iter_bytes) {
        this.writeUint8(byte);
      }
    }
  }

  /**
   * Calculate the encoded size of a DashboardListResponse value.
   */
  calculateSize(value: DashboardListResponseInput): number {
    let size = 0;
    size += 1; // tag (const)
    {
      for (const dashboards_json_item of value.dashboards_json) {
        size += new globalThis.TextEncoder().encode(dashboards_json_item).length;
        size += 4; // dashboards_json_item length prefix (uint32)
      }
    }
    size += 4; // dashboards_json length prefix (uint32)
    return size;
  }
}

export class DashboardListResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardListResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 37) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 37, got " + value.tag);
    }
    value.dashboards_json = [];
    const dashboards_json_length = this.readUint32("big_endian");
    const dashboards_json_length_checked = this.checkItemCount(dashboards_json_length, 32);
    for (let i = 0; i < dashboards_json_length_checked; i++) {
      let dashboards_json__iter: any;
      const dashboards_json__iter_length = this.readUint32("big_endian");
      dashboards_json__iter = this.decodeText(this.readBytesSlice(dashboards_json__iter_length), "utf8", "big_endian");
      value.dashboards_json.push(dashboards_json__iter);
    }
    return value;
  }
}

/**
 * Client → server. Fetches one saved dashboard document from object storage by validated id.
 */
export interface DashboardGetRequestInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  id: string;
}

/**
 * Client → server. Fetches one saved dashboard document from object storage by validated id.
 */
export interface DashboardGetRequestOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  id: string;
}

export type DashboardGetRequest = DashboardGetRequestOutput;

export class DashboardGetRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardGetRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardGetRequestInput): void {
    this.writeUint8(8);
    const value_id_bytes = new globalThis.TextEncoder().encode(value.id);
    this.writeLength(value_id_bytes.length, "uint16", "big_endian");
    for (const byte of value_id_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a DashboardGetRequest value.
   */
  calculateSize(value: DashboardGetRequestInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += new globalThis.TextEncoder().encode(value.id).length;
    size += 2; // id length prefix (uint16)
    return size;
  }
}

export class DashboardGetRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardGetRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 8) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 8, got " + value.tag);
    }
    const id_length = this.readUint16("big_endian");
    value.id = this.decodeText(this.readBytesSlice(id_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Server → client. One terminal response. found = 0 means no dashboard with that id exists (etag and dashboard_json are empty).
 */
export interface DashboardGetResponseInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  found: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  etag: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  dashboard_json: string;
}

/**
 * Server → client. One terminal response. found = 0 means no dashboard with that id exists (etag and dashboard_json are empty).
 */
export interface DashboardGetResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  found: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  etag: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  dashboard_json: string;
}

export type DashboardGetResponse = DashboardGetResponseOutput;

export class DashboardGetResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardGetResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardGetResponseInput): void {
    this.writeUint8(38);
    this.writeUint8(value.found);
    const value_etag_bytes = new globalThis.TextEncoder().encode(value.etag);
    this.writeLength(value_etag_bytes.length, "uint16", "big_endian");
    for (const byte of value_etag_bytes) {
      this.writeUint8(byte);
    }
    const value_dashboard_json_bytes = new globalThis.TextEncoder().encode(value.dashboard_json);
    this.writeLength(value_dashboard_json_bytes.length, "uint32", "big_endian");
    for (const byte of value_dashboard_json_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a DashboardGetResponse value.
   */
  calculateSize(value: DashboardGetResponseInput): number {
    let size = 0;
    size += 2; // tag (const) + found
    size += new globalThis.TextEncoder().encode(value.etag).length;
    size += 2; // etag length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.dashboard_json).length;
    size += 4; // dashboard_json length prefix (uint32)
    return size;
  }
}

export class DashboardGetResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardGetResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 38) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 38, got " + value.tag);
    }
    value.found = this.readUint8();
    const etag_length = this.readUint16("big_endian");
    value.etag = this.decodeText(this.readBytesSlice(etag_length), "utf8", "big_endian");
    const dashboard_json_length = this.readUint32("big_endian");
    value.dashboard_json = this.decodeText(this.readBytesSlice(dashboard_json_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Client → server. Persists a validated dashboard JSON document under _scry/dashboards/v1/<id>.json and updates the local catalog index. expected_etag: empty = unconditional upsert, '*' = create only (fails with QUERY_ERR_CONFLICT if it already exists), any other string = conditional update matching that etag.
 */
export interface DashboardPutRequestInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  id: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  expected_etag: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  dashboard_json: string;
}

/**
 * Client → server. Persists a validated dashboard JSON document under _scry/dashboards/v1/<id>.json and updates the local catalog index. expected_etag: empty = unconditional upsert, '*' = create only (fails with QUERY_ERR_CONFLICT if it already exists), any other string = conditional update matching that etag.
 */
export interface DashboardPutRequestOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  id: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  expected_etag: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  dashboard_json: string;
}

export type DashboardPutRequest = DashboardPutRequestOutput;

export class DashboardPutRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardPutRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardPutRequestInput): void {
    this.writeUint8(9);
    const value_id_bytes = new globalThis.TextEncoder().encode(value.id);
    this.writeLength(value_id_bytes.length, "uint16", "big_endian");
    for (const byte of value_id_bytes) {
      this.writeUint8(byte);
    }
    const value_expected_etag_bytes = new globalThis.TextEncoder().encode(value.expected_etag);
    this.writeLength(value_expected_etag_bytes.length, "uint16", "big_endian");
    for (const byte of value_expected_etag_bytes) {
      this.writeUint8(byte);
    }
    const value_dashboard_json_bytes = new globalThis.TextEncoder().encode(value.dashboard_json);
    this.writeLength(value_dashboard_json_bytes.length, "uint32", "big_endian");
    for (const byte of value_dashboard_json_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a DashboardPutRequest value.
   */
  calculateSize(value: DashboardPutRequestInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += new globalThis.TextEncoder().encode(value.id).length;
    size += 2; // id length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.expected_etag).length;
    size += 2; // expected_etag length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.dashboard_json).length;
    size += 4; // dashboard_json length prefix (uint32)
    return size;
  }
}

export class DashboardPutRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardPutRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 9) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 9, got " + value.tag);
    }
    const id_length = this.readUint16("big_endian");
    value.id = this.decodeText(this.readBytesSlice(id_length), "utf8", "big_endian");
    const expected_etag_length = this.readUint16("big_endian");
    value.expected_etag = this.decodeText(this.readBytesSlice(expected_etag_length), "utf8", "big_endian");
    const dashboard_json_length = this.readUint32("big_endian");
    value.dashboard_json = this.decodeText(this.readBytesSlice(dashboard_json_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Server → client. One terminal response containing the new object-store etag and canonical persisted dashboard JSON.
 */
export interface DashboardPutResponseInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  etag: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  dashboard_json: string;
}

/**
 * Server → client. One terminal response containing the new object-store etag and canonical persisted dashboard JSON.
 */
export interface DashboardPutResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  etag: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint32
   */
  dashboard_json: string;
}

export type DashboardPutResponse = DashboardPutResponseOutput;

export class DashboardPutResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardPutResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardPutResponseInput): void {
    this.writeUint8(39);
    const value_etag_bytes = new globalThis.TextEncoder().encode(value.etag);
    this.writeLength(value_etag_bytes.length, "uint16", "big_endian");
    for (const byte of value_etag_bytes) {
      this.writeUint8(byte);
    }
    const value_dashboard_json_bytes = new globalThis.TextEncoder().encode(value.dashboard_json);
    this.writeLength(value_dashboard_json_bytes.length, "uint32", "big_endian");
    for (const byte of value_dashboard_json_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a DashboardPutResponse value.
   */
  calculateSize(value: DashboardPutResponseInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += new globalThis.TextEncoder().encode(value.etag).length;
    size += 2; // etag length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.dashboard_json).length;
    size += 4; // dashboard_json length prefix (uint32)
    return size;
  }
}

export class DashboardPutResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardPutResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 39) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 39, got " + value.tag);
    }
    const etag_length = this.readUint16("big_endian");
    value.etag = this.decodeText(this.readBytesSlice(etag_length), "utf8", "big_endian");
    const dashboard_json_length = this.readUint32("big_endian");
    value.dashboard_json = this.decodeText(this.readBytesSlice(dashboard_json_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Client → server. Deletes _scry/dashboards/v1/<id>.json from object storage and removes its catalog index row. Non-empty expected_etag requires the live object's etag to match or returns QUERY_ERR_CONFLICT.
 */
export interface DashboardDeleteRequestInput {
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  id: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  expected_etag: string;
}

/**
 * Client → server. Deletes _scry/dashboards/v1/<id>.json from object storage and removes its catalog index row. Non-empty expected_etag requires the live object's etag to match or returns QUERY_ERR_CONFLICT.
 */
export interface DashboardDeleteRequestOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  id: string;
  /**
   * String kind: length_prefixed
   * Encoding: utf8
   * Length prefix type: uint16
   */
  expected_etag: string;
}

export type DashboardDeleteRequest = DashboardDeleteRequestOutput;

export class DashboardDeleteRequestEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardDeleteRequestInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardDeleteRequestInput): void {
    this.writeUint8(10);
    const value_id_bytes = new globalThis.TextEncoder().encode(value.id);
    this.writeLength(value_id_bytes.length, "uint16", "big_endian");
    for (const byte of value_id_bytes) {
      this.writeUint8(byte);
    }
    const value_expected_etag_bytes = new globalThis.TextEncoder().encode(value.expected_etag);
    this.writeLength(value_expected_etag_bytes.length, "uint16", "big_endian");
    for (const byte of value_expected_etag_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a DashboardDeleteRequest value.
   */
  calculateSize(value: DashboardDeleteRequestInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += new globalThis.TextEncoder().encode(value.id).length;
    size += 2; // id length prefix (uint16)
    size += new globalThis.TextEncoder().encode(value.expected_etag).length;
    size += 2; // expected_etag length prefix (uint16)
    return size;
  }
}

export class DashboardDeleteRequestDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardDeleteRequestOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 10) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 10, got " + value.tag);
    }
    const id_length = this.readUint16("big_endian");
    value.id = this.decodeText(this.readBytesSlice(id_length), "utf8", "big_endian");
    const expected_etag_length = this.readUint16("big_endian");
    value.expected_etag = this.decodeText(this.readBytesSlice(expected_etag_length), "utf8", "big_endian");
    return value;
  }
}

/**
 * Server → client. One terminal response. deleted = 1 when an object was removed, 0 when it was already absent.
 */
export interface DashboardDeleteResponseInput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  deleted: number;
}

/**
 * Server → client. One terminal response. deleted = 1 when an object was removed, 0 when it was already absent.
 */
export interface DashboardDeleteResponseOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  deleted: number;
}

export type DashboardDeleteResponse = DashboardDeleteResponseOutput;

export class DashboardDeleteResponseEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: DashboardDeleteResponseInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: DashboardDeleteResponseInput): void {
    this.writeUint8(40);
    this.writeUint8(value.deleted);
  }

  /**
   * Calculate the encoded size of a DashboardDeleteResponse value.
   */
  calculateSize(_value: DashboardDeleteResponseInput): number {
    return 2; // tag (const) + deleted
  }
}

export class DashboardDeleteResponseDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): DashboardDeleteResponseOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 40) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 40, got " + value.tag);
    }
    value.deleted = this.readUint8();
    return value;
  }
}

/**
 * Server → client. The Arrow IPC schema message, exactly one per query, sent before any BatchMsg. `ipc_bytes` is the output of arrow::ipc::writer::write_message for the schema EncodedData — continuation marker, length prefix, flatbuf, padding, body, all included — so the client can feed it directly into an arrow::ipc::reader::StreamDecoder without reconstructing the IPC framing.
 */
export interface SchemaMsgInput {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  ipc_bytes: number[];
}

/**
 * Server → client. The Arrow IPC schema message, exactly one per query, sent before any BatchMsg. `ipc_bytes` is the output of arrow::ipc::writer::write_message for the schema EncodedData — continuation marker, length prefix, flatbuf, padding, body, all included — so the client can feed it directly into an arrow::ipc::reader::StreamDecoder without reconstructing the IPC framing.
 */
export interface SchemaMsgOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  ipc_bytes: number[];
}

export type SchemaMsg = SchemaMsgOutput;

export class SchemaMsgEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: SchemaMsgInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: SchemaMsgInput): void {
    this.writeUint8(16);
    this.writeLength(value.ipc_bytes.length, "uint32", "big_endian");
    for (let value_ipc_bytes__iter_index = 0; value_ipc_bytes__iter_index < value.ipc_bytes.length; value_ipc_bytes__iter_index++) {
      const value_ipc_bytes__iter = value.ipc_bytes[value_ipc_bytes__iter_index];
      this.writeUint8(value_ipc_bytes__iter);
    }
  }

  /**
   * Calculate the encoded size of a SchemaMsg value.
   */
  calculateSize(value: SchemaMsgInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += value.ipc_bytes.length;
    size += 4; // ipc_bytes length prefix (uint32)
    return size;
  }
}

export class SchemaMsgDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): SchemaMsgOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 16) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 16, got " + value.tag);
    }
    value.ipc_bytes = [];
    const ipc_bytes_length = this.readUint32("big_endian");
    const ipc_bytes_length_checked = this.checkItemCount(ipc_bytes_length, 8);
    for (let i = 0; i < ipc_bytes_length_checked; i++) {
      let ipc_bytes__iter: any;
      ipc_bytes__iter = this.readUint8();
      value.ipc_bytes.push(ipc_bytes__iter);
    }
    return value;
  }
}

/**
 * Server → client. One fully IPC-framed message (record batch or dictionary batch). Server produces these via arrow::ipc::writer::write_message; client feeds them to arrow::ipc::reader::StreamDecoder verbatim. Carries dictionary-batch messages too — they're indistinguishable on the wire and StreamDecoder routes by the IPC message header.
 */
export interface BatchMsgInput {
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  ipc_bytes: number[];
}

/**
 * Server → client. One fully IPC-framed message (record batch or dictionary batch). Server produces these via arrow::ipc::writer::write_message; client feeds them to arrow::ipc::reader::StreamDecoder verbatim. Carries dictionary-batch messages too — they're indistinguishable on the wire and StreamDecoder routes by the IPC message header.
 */
export interface BatchMsgOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * Bytes
   * Raw byte array. Sugar for array of uint8 — same wire format, simpler schema definition.
   */
  ipc_bytes: number[];
}

export type BatchMsg = BatchMsgOutput;

export class BatchMsgEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: BatchMsgInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: BatchMsgInput): void {
    this.writeUint8(17);
    this.writeLength(value.ipc_bytes.length, "uint32", "big_endian");
    for (let value_ipc_bytes__iter_index = 0; value_ipc_bytes__iter_index < value.ipc_bytes.length; value_ipc_bytes__iter_index++) {
      const value_ipc_bytes__iter = value.ipc_bytes[value_ipc_bytes__iter_index];
      this.writeUint8(value_ipc_bytes__iter);
    }
  }

  /**
   * Calculate the encoded size of a BatchMsg value.
   */
  calculateSize(value: BatchMsgInput): number {
    let size = 0;
    size += 1; // tag (const)
    size += value.ipc_bytes.length;
    size += 4; // ipc_bytes length prefix (uint32)
    return size;
  }
}

export class BatchMsgDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): BatchMsgOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 17) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 17, got " + value.tag);
    }
    value.ipc_bytes = [];
    const ipc_bytes_length = this.readUint32("big_endian");
    const ipc_bytes_length_checked = this.checkItemCount(ipc_bytes_length, 8);
    for (let i = 0; i < ipc_bytes_length_checked; i++) {
      let ipc_bytes__iter: any;
      ipc_bytes__iter = this.readUint8();
      value.ipc_bytes.push(ipc_bytes__iter);
    }
    return value;
  }
}

/**
 * Server → client. Non-terminal reset: all schema, dictionaries, batches, rows, and counts from superseded_attempt are invalid. The next frame must be a fresh SchemaMsg for next_attempt.
 */
export interface ResponseSupersededInput {
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  superseded_attempt: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  next_attempt: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  reason: number;
}

/**
 * Server → client. Non-terminal reset: all schema, dictionaries, batches, rows, and counts from superseded_attempt are invalid. The next frame must be a fresh SchemaMsg for next_attempt.
 */
export interface ResponseSupersededOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  superseded_attempt: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  next_attempt: number;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  reason: number;
}

export type ResponseSuperseded = ResponseSupersededOutput;

export class ResponseSupersededEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: ResponseSupersededInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: ResponseSupersededInput): void {
    this.writeUint8(18);
    this.writeUint32(value.superseded_attempt, "big_endian");
    this.writeUint32(value.next_attempt, "big_endian");
    this.writeUint8(value.reason);
  }

  /**
   * Calculate the encoded size of a ResponseSuperseded value.
   */
  calculateSize(_value: ResponseSupersededInput): number {
    return 10; // tag (const) + superseded_attempt + next_attempt + reason
  }
}

export class ResponseSupersededDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): ResponseSupersededOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 18) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 18, got " + value.tag);
    }
    value.superseded_attempt = this.readUint32("big_endian");
    value.next_attempt = this.readUint32("big_endian");
    value.reason = this.readUint8();
    return value;
  }
}

/**
 * One ingester's contribution to a `live: true` logs query (D-054). A query is NOT scattered across query daemons — each daemon converges its own catalog and reads blocks itself — so this is the only server-side fan-out there is, and it exists only for the live merge.
 */
export interface LiveNodeTimingInput {
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint16
   */
  addr: string;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  elapsed_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  rows: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ok: number;
}

/**
 * One ingester's contribution to a `live: true` logs query (D-054). A query is NOT scattered across query daemons — each daemon converges its own catalog and reads blocks itself — so this is the only server-side fan-out there is, and it exists only for the live merge.
 */
export interface LiveNodeTimingOutput {
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint16
   */
  addr: string;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  elapsed_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  rows: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  ok: number;
}

export type LiveNodeTiming = LiveNodeTimingOutput;

export class LiveNodeTimingEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: LiveNodeTimingInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: LiveNodeTimingInput): void {
    const value_addr_bytes = Array.from(value.addr, c => c.charCodeAt(0));
    this.writeLength(value_addr_bytes.length, "uint16", "big_endian");
    for (const byte of value_addr_bytes) {
      this.writeUint8(byte);
    }
    this.writeUint64(value.elapsed_us, "big_endian");
    this.writeUint64(value.rows, "big_endian");
    this.writeUint8(value.ok);
  }

  /**
   * Calculate the encoded size of a LiveNodeTiming value.
   */
  calculateSize(value: LiveNodeTimingInput): number {
    let size = 0;
    size += value.addr.length;
    size += 19; // addr length prefix (uint16) + elapsed_us + rows + ok
    return size;
  }
}

export class LiveNodeTimingDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): LiveNodeTimingOutput {
    const value: any = {};

    const addr_length = this.readUint16("big_endian");
    value.addr = this.decodeText(this.readBytesSlice(addr_length), "ascii", "big_endian");
    value.elapsed_us = this.readUint64("big_endian");
    value.rows = this.readUint64("big_endian");
    value.ok = this.readUint8();
    return value;
  }
}

/**
 * Server → client. Non-terminal per-query timing breakdown, sent immediately before EndOfStream. Answers 'was that transfer, planning, or execution?' without reading the daemon's logs. All durations are MICROseconds (milliseconds would round an entire cache-hit path to 0) and are measured on the server that served this query. Sent unconditionally rather than behind an opt-in flag: it is ~120 bytes once per query, and an opt-in would make the numbers missing exactly when someone is chasing a slow query.
 * Deliberately its OWN frame rather than extra fields on EndOfStream: the terminator is written through the result cache's tee and is therefore part of the cached entry, so timings living inside it would replay the original miss's breakdown on every subsequent 2 ms cache hit — stale precisely when it matters. QueryStats is written outside the tee and is always fresh; on a cache hit it reports the hit's own (small) numbers with cache_hit = 1.
 * NOTHING IS SMEARED: server_total_us is measured independently of the phases, so a client should render `server_total_us - Σ(phases)` as an explicit 'other' bucket rather than distributing it. The df_* fields are DataFusion's own leaf metrics summed ACROSS PARTITIONS and can legitimately exceed the wall-clock phase that contains them — they are a labelled detail group, never timeline slices. A phase that did not run is 0 (e.g. live_fetch_us on a non-live query, plan_us on a cache hit).
 */
export interface QueryStatsInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  server_total_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  admission_wait_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  catalog_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  cache_lookup_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  live_fetch_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  register_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  plan_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  execute_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  serialize_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  write_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  postings_fetch_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  bloom_fetch_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  df_opening_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  df_scanning_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  df_compute_us: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  cache_hit: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  attempts: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  blocks_considered: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  blocks_scanned: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  bytes_scanned: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint16
   */
  node_id: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  live_nodes: LiveNodeTimingInput[];
}

/**
 * Server → client. Non-terminal per-query timing breakdown, sent immediately before EndOfStream. Answers 'was that transfer, planning, or execution?' without reading the daemon's logs. All durations are MICROseconds (milliseconds would round an entire cache-hit path to 0) and are measured on the server that served this query. Sent unconditionally rather than behind an opt-in flag: it is ~120 bytes once per query, and an opt-in would make the numbers missing exactly when someone is chasing a slow query.
 * Deliberately its OWN frame rather than extra fields on EndOfStream: the terminator is written through the result cache's tee and is therefore part of the cached entry, so timings living inside it would replay the original miss's breakdown on every subsequent 2 ms cache hit — stale precisely when it matters. QueryStats is written outside the tee and is always fresh; on a cache hit it reports the hit's own (small) numbers with cache_hit = 1.
 * NOTHING IS SMEARED: server_total_us is measured independently of the phases, so a client should render `server_total_us - Σ(phases)` as an explicit 'other' bucket rather than distributing it. The df_* fields are DataFusion's own leaf metrics summed ACROSS PARTITIONS and can legitimately exceed the wall-clock phase that contains them — they are a labelled detail group, never timeline slices. A phase that did not run is 0 (e.g. live_fetch_us on a non-live query, plan_us on a cache hit).
 */
export interface QueryStatsOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  server_total_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  admission_wait_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  catalog_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  cache_lookup_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  live_fetch_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  register_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  plan_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  execute_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  serialize_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  write_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  postings_fetch_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  bloom_fetch_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  df_opening_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  df_scanning_us: bigint;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  df_compute_us: bigint;
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  cache_hit: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  attempts: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  blocks_considered: number;
  /**
   * 32-bit Unsigned Integer
   * Fixed-width 32-bit unsigned integer (0-4294967295). Respects endianness configuration.
   */
  blocks_scanned: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  bytes_scanned: bigint;
  /**
   * String kind: length_prefixed
   * Encoding: ascii
   * Length prefix type: uint16
   */
  node_id: string;
  /**
   * Array
   * Collection of elements of the same type. Supports fixed-length, length-prefixed, byte-length-prefixed, field-referenced, and null-terminated arrays.
   *
   * @remarks
   *
   * Array kind: length_prefixed
   * Length prefix type: uint16
   */
  live_nodes: LiveNodeTimingOutput[];
}

export type QueryStats = QueryStatsOutput;

export class QueryStatsEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: QueryStatsInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: QueryStatsInput): void {
    this.writeUint8(30);
    this.writeUint64(value.server_total_us, "big_endian");
    this.writeUint64(value.admission_wait_us, "big_endian");
    this.writeUint64(value.catalog_us, "big_endian");
    this.writeUint64(value.cache_lookup_us, "big_endian");
    this.writeUint64(value.live_fetch_us, "big_endian");
    this.writeUint64(value.register_us, "big_endian");
    this.writeUint64(value.plan_us, "big_endian");
    this.writeUint64(value.execute_us, "big_endian");
    this.writeUint64(value.serialize_us, "big_endian");
    this.writeUint64(value.write_us, "big_endian");
    this.writeUint64(value.postings_fetch_us, "big_endian");
    this.writeUint64(value.bloom_fetch_us, "big_endian");
    this.writeUint64(value.df_opening_us, "big_endian");
    this.writeUint64(value.df_scanning_us, "big_endian");
    this.writeUint64(value.df_compute_us, "big_endian");
    this.writeUint8(value.cache_hit);
    this.writeUint32(value.attempts, "big_endian");
    this.writeUint32(value.blocks_considered, "big_endian");
    this.writeUint32(value.blocks_scanned, "big_endian");
    this.writeUint64(value.bytes_scanned, "big_endian");
    const value_node_id_bytes = Array.from(value.node_id, c => c.charCodeAt(0));
    this.writeLength(value_node_id_bytes.length, "uint16", "big_endian");
    for (const byte of value_node_id_bytes) {
      this.writeUint8(byte);
    }
    this.writeLength(value.live_nodes.length, "uint16", "big_endian");
    for (let value_live_nodes__iter_index = 0; value_live_nodes__iter_index < value.live_nodes.length; value_live_nodes__iter_index++) {
      const value_live_nodes__iter = value.live_nodes[value_live_nodes__iter_index];
      const encoder_value_live_nodes__iter = new LiveNodeTimingEncoder();
      this.beginNested(encoder_value_live_nodes__iter);
      encoder_value_live_nodes__iter.encodeContent(value_live_nodes__iter);
      this.endNested(encoder_value_live_nodes__iter);
    }
  }

  /**
   * Calculate the encoded size of a QueryStats value.
   */
  calculateSize(value: QueryStatsInput): number {
    let size = 0;
    size += 142; // tag (const) + server_total_us + admission_wait_us + catalog_us + cache_lookup_us + live_fetch_us + register_us + plan_us + execute_us + serialize_us + write_us + postings_fetch_us + bloom_fetch_us + df_opening_us + df_scanning_us + df_compute_us + cache_hit + attempts + blocks_considered + blocks_scanned + bytes_scanned
    size += value.node_id.length;
    size += 2; // node_id length prefix (uint16)
    {
      const live_nodes_encoder = new LiveNodeTimingEncoder();
      for (const live_nodes_item of value.live_nodes) {
        size += live_nodes_encoder.calculateSize(live_nodes_item);
      }
    }
    size += 2; // live_nodes length prefix (uint16)
    return size;
  }
}

export class QueryStatsDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): QueryStatsOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 30) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 30, got " + value.tag);
    }
    value.server_total_us = this.readUint64("big_endian");
    value.admission_wait_us = this.readUint64("big_endian");
    value.catalog_us = this.readUint64("big_endian");
    value.cache_lookup_us = this.readUint64("big_endian");
    value.live_fetch_us = this.readUint64("big_endian");
    value.register_us = this.readUint64("big_endian");
    value.plan_us = this.readUint64("big_endian");
    value.execute_us = this.readUint64("big_endian");
    value.serialize_us = this.readUint64("big_endian");
    value.write_us = this.readUint64("big_endian");
    value.postings_fetch_us = this.readUint64("big_endian");
    value.bloom_fetch_us = this.readUint64("big_endian");
    value.df_opening_us = this.readUint64("big_endian");
    value.df_scanning_us = this.readUint64("big_endian");
    value.df_compute_us = this.readUint64("big_endian");
    value.cache_hit = this.readUint8();
    value.attempts = this.readUint32("big_endian");
    value.blocks_considered = this.readUint32("big_endian");
    value.blocks_scanned = this.readUint32("big_endian");
    value.bytes_scanned = this.readUint64("big_endian");
    const node_id_length = this.readUint16("big_endian");
    value.node_id = this.decodeText(this.readBytesSlice(node_id_length), "ascii", "big_endian");
    value.live_nodes = [];
    const live_nodes_length = this.readUint16("big_endian");
    const live_nodes_length_checked = this.checkItemCount(live_nodes_length, 152);
    for (let i = 0; i < live_nodes_length_checked; i++) {
      let live_nodes__iter: any;
      live_nodes__iter = {};
      const live_nodes__iter_addr_length = this.readUint16("big_endian");
      live_nodes__iter.addr = this.decodeText(this.readBytesSlice(live_nodes__iter_addr_length), "ascii", "big_endian");
      live_nodes__iter.elapsed_us = this.readUint64("big_endian");
      live_nodes__iter.rows = this.readUint64("big_endian");
      live_nodes__iter.ok = this.readUint8();
      value.live_nodes.push(live_nodes__iter);
    }
    return value;
  }
}

/**
 * Server → client. Signals normal completion of the query. total_rows is the server-computed row count across all emitted BatchMsg payloads; the client can cross-check its own count against this value.
 */
export interface EndOfStreamInput {
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  total_rows: bigint;
}

/**
 * Server → client. Signals normal completion of the query. total_rows is the server-computed row count across all emitted BatchMsg payloads; the client can cross-check its own count against this value.
 */
export interface EndOfStreamOutput {
  /**
   * 8-bit Unsigned Integer
   * Fixed-width 8-bit unsigned integer (0-255). Single byte, no endianness concerns.
   */
  tag: number;
  /**
   * 64-bit Unsigned Integer
   * Fixed-width 64-bit unsigned integer (0-18446744073709551615). Respects endianness configuration.
   */
  total_rows: bigint;
}

export type EndOfStream = EndOfStreamOutput;

export class EndOfStreamEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: EndOfStreamInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: EndOfStreamInput): void {
    this.writeUint8(31);
    this.writeUint64(value.total_rows, "big_endian");
  }

  /**
   * Calculate the encoded size of a EndOfStream value.
   */
  calculateSize(_value: EndOfStreamInput): number {
    return 9; // tag (const) + total_rows
  }
}

export class EndOfStreamDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): EndOfStreamOutput {
    const value: any = {};

    value.tag = this.readUint8();
    if (value.tag !== 31) {
      throw new BinSchemaError(ErrorCode.INVALID_VALUE, "Field 'tag': expected the constant 31, got " + value.tag);
    }
    value.total_rows = this.readUint64("big_endian");
    return value;
  }
}

/**
 * Server → client. Signals abnormal termination. The connection is closed after this frame; the client should not expect any further frames. code is one of the QUERY_ERR_* constants; message is human-readable context for logging.
 */
export interface StreamErrorInput {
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
 * Server → client. Signals abnormal termination. The connection is closed after this frame; the client should not expect any further frames. code is one of the QUERY_ERR_* constants; message is human-readable context for logging.
 */
export interface StreamErrorOutput {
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

export type StreamError = StreamErrorOutput;

export class StreamErrorEncoder extends BitStreamEncoder {
  constructor() {
    super("msb_first");
  }

  encode(value: StreamErrorInput): Uint8Array {
    this.encodeContent(value);
    return this.finish();
  }

  /** Encode a value nested in another one, between its beginNested and endNested. */
  encodeContent(value: StreamErrorInput): void {
    this.writeUint8(240);
    this.writeUint16(value.code, "big_endian");
    const value_message_bytes = new globalThis.TextEncoder().encode(value.message);
    this.writeLength(value_message_bytes.length, "uint16", "big_endian");
    for (const byte of value_message_bytes) {
      this.writeUint8(byte);
    }
  }

  /**
   * Calculate the encoded size of a StreamError value.
   */
  calculateSize(value: StreamErrorInput): number {
    let size = 0;
    size += 3; // tag (const) + code
    size += new globalThis.TextEncoder().encode(value.message).length;
    size += 2; // message length prefix (uint16)
    return size;
  }
}

export class StreamErrorDecoder extends SeekableBitStreamDecoder {
  constructor(input: Uint8Array | number[] | string, protected context?: any) {
    const reader = createReader(input);
    super(reader, "msb_first");
  }

  decode(): StreamErrorOutput {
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

