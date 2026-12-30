import { create } from "@bufbuild/protobuf";
import { durationFromMs, timestampFromDate } from "@bufbuild/protobuf/wkt";
import { createClient, type Client, type Transport } from "@connectrpc/connect";
import {
  ActivityStatus,
  AcquireExecutionRequestSchema,
  ApplyExecutionMutationsRequestSchema,
  DeleteActivityRequestSchema,
  DeleteClaimRequestSchema,
  DeleteEventRequestSchema,
  DeleteRunRequestSchema,
  DeleteTimerRequestSchema,
  DeleteWorkflowRequestSchema,
  DeliverEventRequestSchema,
  DueTimersRequestSchema,
  EventDeliveryCapability,
  EventDeliveryDisposition,
  FencedExecutionCapability,
  GetActivityRequestSchema,
  GetClaimRequestSchema,
  GetEventRequestSchema,
  GetExecutionOperationRequestSchema,
  GetLatestWorkflowRunRequestSchema,
  GetStoreCapabilitiesRequestSchema,
  GetTimerRequestSchema,
  GetWorkflowRequestSchema,
  ListActivitiesRequestSchema,
  ListClaimsRequestSchema,
  ListEventsRequestSchema,
  ListTimersRequestSchema,
  ListWorkflowsRequestSchema,
  PutActivityRequestSchema,
  PutEventRequestSchema,
  PutTimerRequestSchema,
  PutWorkflowRequestSchema,
  RecordQueryService,
  RecordQueryServiceDueTimersRequestSchema,
  RecordQueryServiceListActivitiesRequestSchema,
  RecordSchemaVersion,
  RecordStoreService,
  ReleaseExecutionRequestSchema,
  RenewExecutionRequestSchema,
  SweepRequestSchema,
  TimerStatus,
  TryCreateClaimRequestSchema,
  WorkflowStatus,
  type AcquireExecutionRequest,
  type AcquireExecutionResponse,
  type ActivityKey,
  type ActivityRecord,
  type ApplyExecutionMutationsRequest,
  type ApplyExecutionMutationsResponse,
  type ClaimCapability,
  type ClaimKey,
  type ClaimRecord,
  type DueTimer,
  type EventKey,
  type EventRecord,
  type GetExecutionOperationRequest,
  type GetExecutionOperationResponse,
  type LatestWorkflowRunPointer,
  type ReleaseExecutionRequest,
  type ReleaseExecutionResponse,
  type RenewExecutionRequest,
  type RenewExecutionResponse,
  type TimerKey,
  type TimerRecord,
  type WorkflowKey,
  type WorkflowRecord,
} from "./gen/temporaless/v1/temporaless_pb.js";

export type FencedExecutionCapabilities = {
  capability: FencedExecutionCapability;
  storeIncarnation: string;
};

export type RecordStoreClient = Client<typeof RecordStoreService>;
export type RecordQueryClient = Client<typeof RecordQueryService>;

export type ListWorkflowsOptions = {
  namespace?: string;
  workflowId?: string;
  status?: WorkflowStatus;
  orderBy?: string;
  pageSize?: number;
  pageToken?: string;
};

export type ListActivitiesOptions = {
  namespace?: string;
  workflowId?: string;
  runId?: string;
  status?: ActivityStatus;
  orderBy?: string;
  pageSize?: number;
  pageToken?: string;
};

export type SweepOptions = {
  namespace?: string;
  now: Date;
  maxAgeMs: number;
};

export type ListResult<T> = {
  records: T[];
  nextPageToken: string;
};

export class ConnectStore {
  constructor(private readonly client: RecordStoreClient) {}

  static fromTransport(transport: Transport): ConnectStore {
    return new ConnectStore(createClient(RecordStoreService, transport));
  }

  async getWorkflow(key: WorkflowKey): Promise<WorkflowRecord | undefined> {
    const response = await this.client.getWorkflow(
      create(GetWorkflowRequestSchema, { key }),
    );
    return response.found ? response.record : undefined;
  }

  async putWorkflow(record: WorkflowRecord): Promise<void> {
    await this.client.putWorkflow(create(PutWorkflowRequestSchema, { record }));
  }

  async getLatestWorkflowRun(
    namespace: string,
    workflowId: string,
  ): Promise<LatestWorkflowRunPointer | undefined> {
    const response = await this.client.getLatestWorkflowRun(
      create(GetLatestWorkflowRunRequestSchema, { namespace, workflowId }),
    );
    return response.found ? response.pointer : undefined;
  }

  async deleteWorkflow(key: WorkflowKey): Promise<boolean> {
    const response = await this.client.deleteWorkflow(
      create(DeleteWorkflowRequestSchema, { key }),
    );
    return response.deleted;
  }

  async deleteRun(key: WorkflowKey): Promise<number> {
    const response = await this.client.deleteRun(
      create(DeleteRunRequestSchema, { key }),
    );
    return response.deleted;
  }

  async getActivity(key: ActivityKey): Promise<ActivityRecord | undefined> {
    const response = await this.client.getActivity(
      create(GetActivityRequestSchema, { key }),
    );
    return response.found ? response.record : undefined;
  }

  async putActivity(record: ActivityRecord): Promise<void> {
    await this.client.putActivity(create(PutActivityRequestSchema, { record }));
  }

  async listActivities(key: WorkflowKey): Promise<ActivityRecord[]> {
    const response = await this.client.listActivities(
      create(ListActivitiesRequestSchema, { key }),
    );
    return response.records;
  }

  async deleteActivity(key: ActivityKey): Promise<boolean> {
    const response = await this.client.deleteActivity(
      create(DeleteActivityRequestSchema, { key }),
    );
    return response.deleted;
  }

  async getTimer(key: TimerKey): Promise<TimerRecord | undefined> {
    const response = await this.client.getTimer(
      create(GetTimerRequestSchema, { key }),
    );
    return response.found ? response.record : undefined;
  }

  async putTimer(record: TimerRecord): Promise<void> {
    await this.client.putTimer(create(PutTimerRequestSchema, { record }));
  }

  async listTimers(
    key: WorkflowKey,
    status: TimerStatus = TimerStatus.UNSPECIFIED,
  ): Promise<TimerRecord[]> {
    const response = await this.client.listTimers(
      create(ListTimersRequestSchema, { key, status }),
    );
    return response.records;
  }

  async deleteTimer(key: TimerKey): Promise<boolean> {
    const response = await this.client.deleteTimer(
      create(DeleteTimerRequestSchema, { key }),
    );
    return response.deleted;
  }

  async dueTimers(namespace: string, now: Date): Promise<DueTimer[]> {
    const response = await this.client.dueTimers(
      create(DueTimersRequestSchema, {
        namespace,
        now: timestampFromDate(now),
      }),
    );
    return response.due;
  }

  async getEvent(key: EventKey): Promise<EventRecord | undefined> {
    const response = await this.client.getEvent(
      create(GetEventRequestSchema, { key }),
    );
    return response.found ? response.record : undefined;
  }

  async putEvent(record: EventRecord): Promise<void> {
    await this.client.putEvent(create(PutEventRequestSchema, { record }));
  }

  async eventDeliveryCapability(): Promise<EventDeliveryCapability> {
    const response = await this.client.getStoreCapabilities(
      create(GetStoreCapabilitiesRequestSchema),
    );
    switch (response.eventDeliveryCapability) {
      case EventDeliveryCapability.UNSPECIFIED:
      case EventDeliveryCapability.NO_ATOMIC_CREATE:
        return EventDeliveryCapability.NO_ATOMIC_CREATE;
      case EventDeliveryCapability.CREATE_ONLY:
        return EventDeliveryCapability.CREATE_ONLY;
      default:
        throw new Error(
          `Store returned invalid event delivery capability ${response.eventDeliveryCapability}`,
        );
    }
  }

  async deliverEvent(record: EventRecord): Promise<EventDeliveryDisposition> {
    validateDeliverableEventRecord(record);
    const response = await this.client.deliverEvent(
      create(DeliverEventRequestSchema, { record }),
    );
    switch (response.disposition) {
      case EventDeliveryDisposition.CREATED:
      case EventDeliveryDisposition.IDEMPOTENT:
        return response.disposition;
      default:
        throw new Error(
          `Store returned invalid event delivery disposition ${response.disposition}`,
        );
    }
  }

  async listEvents(key: WorkflowKey): Promise<EventRecord[]> {
    const response = await this.client.listEvents(
      create(ListEventsRequestSchema, { key }),
    );
    return response.records;
  }

  async deleteEvent(key: EventKey): Promise<boolean> {
    const response = await this.client.deleteEvent(
      create(DeleteEventRequestSchema, { key }),
    );
    return response.deleted;
  }

  async getClaim(key: ClaimKey): Promise<ClaimRecord | undefined> {
    const response = await this.client.getClaim(
      create(GetClaimRequestSchema, { key }),
    );
    return response.found ? response.record : undefined;
  }

  async listClaims(key: WorkflowKey): Promise<ClaimRecord[]> {
    const response = await this.client.listClaims(
      create(ListClaimsRequestSchema, { key }),
    );
    return response.records;
  }

  async tryCreateClaim(record: ClaimRecord): Promise<boolean> {
    const response = await this.client.tryCreateClaim(
      create(TryCreateClaimRequestSchema, { record }),
    );
    return response.created;
  }

  async deleteClaim(key: ClaimKey): Promise<boolean> {
    const response = await this.client.deleteClaim(
      create(DeleteClaimRequestSchema, { key }),
    );
    return response.deleted;
  }

  async claimCapability(): Promise<ClaimCapability> {
    const response = await this.client.getStoreCapabilities(
      create(GetStoreCapabilitiesRequestSchema),
    );
    return response.claimCapability;
  }

  async fencedExecutionCapabilities(): Promise<FencedExecutionCapabilities> {
    const response = await this.client.getStoreCapabilities(
      create(GetStoreCapabilitiesRequestSchema),
    );
    const capability = response.fencedExecutionCapability;
    if (
      capability === FencedExecutionCapability.UNSPECIFIED ||
      capability === FencedExecutionCapability.UNSUPPORTED
    ) {
      return {
        capability: FencedExecutionCapability.UNSUPPORTED,
        storeIncarnation: "",
      };
    }
    if (capability === FencedExecutionCapability.ATOMIC_RUN_MUTATIONS) {
      const storeIncarnation = response.fencedExecutionStoreIncarnation;
      const byteLength = new TextEncoder().encode(storeIncarnation).length;
      if (byteLength < 1 || byteLength > 256) {
        throw new Error(
          "fenced execution store advertised ATOMIC_RUN_MUTATIONS without a valid store incarnation",
        );
      }
      return { capability, storeIncarnation };
    }
    throw new Error(`fenced execution is not implemented: capability ${capability}`);
  }

  async fencedExecutionCapability(): Promise<FencedExecutionCapability> {
    const { capability } = await this.fencedExecutionCapabilities();
    return capability;
  }

  async acquireExecution(
    request: AcquireExecutionRequest,
  ): Promise<AcquireExecutionResponse> {
    const response = await this.client.acquireExecution(
      create(AcquireExecutionRequestSchema, request),
    );
    if (response.receipt === undefined) {
      throw new Error("AcquireExecution response is missing receipt");
    }
    return response;
  }

  async renewExecution(
    request: RenewExecutionRequest,
  ): Promise<RenewExecutionResponse> {
    const response = await this.client.renewExecution(
      create(RenewExecutionRequestSchema, request),
    );
    if (response.receipt === undefined) {
      throw new Error("RenewExecution response is missing receipt");
    }
    return response;
  }

  async releaseExecution(
    request: ReleaseExecutionRequest,
  ): Promise<ReleaseExecutionResponse> {
    const response = await this.client.releaseExecution(
      create(ReleaseExecutionRequestSchema, request),
    );
    if (response.receipt === undefined) {
      throw new Error("ReleaseExecution response is missing receipt");
    }
    return response;
  }

  async applyExecutionMutations(
    request: ApplyExecutionMutationsRequest,
  ): Promise<ApplyExecutionMutationsResponse> {
    const response = await this.client.applyExecutionMutations(
      create(ApplyExecutionMutationsRequestSchema, request),
    );
    if (response.receipt === undefined) {
      throw new Error("ApplyExecutionMutations response is missing receipt");
    }
    return response;
  }

  async getExecutionOperation(
    request: GetExecutionOperationRequest,
  ): Promise<GetExecutionOperationResponse> {
    const response = await this.client.getExecutionOperation(
      create(GetExecutionOperationRequestSchema, request),
    );
    if (response.found !== (response.receipt !== undefined)) {
      throw new Error(
        `GetExecutionOperation response has found=${response.found} with receipt present=${response.receipt !== undefined}`,
      );
    }
    return response;
  }
}

function validateDeliverableEventRecord(record: EventRecord): void {
  if (record.schemaVersion !== RecordSchemaVersion.EVENT) {
    throw new Error(
      `Event record has schema version ${record.schemaVersion}, expected ${RecordSchemaVersion.EVENT}`,
    );
  }
  if (record.key === undefined) {
    throw new Error("Event record key is required");
  }
  if (record.payload === undefined) {
    throw new Error("Event record payload is required");
  }
  if (record.receivedAt === undefined) {
    throw new Error("Event record received_at is required");
  }
}

export class ConnectQueryStore {
  constructor(private readonly client: RecordQueryClient) {}

  static fromTransport(transport: Transport): ConnectQueryStore {
    return new ConnectQueryStore(createClient(RecordQueryService, transport));
  }

  async listWorkflows(
    options: ListWorkflowsOptions = {},
  ): Promise<ListResult<WorkflowRecord>> {
    const response = await this.client.listWorkflows(
      create(ListWorkflowsRequestSchema, {
        namespace: options.namespace ?? "",
        workflowId: options.workflowId ?? "",
        status: options.status ?? WorkflowStatus.UNSPECIFIED,
        orderBy: options.orderBy ?? "",
        pageSize: options.pageSize ?? 0,
        pageToken: options.pageToken ?? "",
      }),
    );
    return {
      records: response.records,
      nextPageToken: response.nextPageToken,
    };
  }

  async listActivities(
    options: ListActivitiesOptions = {},
  ): Promise<ListResult<ActivityRecord>> {
    const response = await this.client.listActivities(
      create(RecordQueryServiceListActivitiesRequestSchema, {
        namespace: options.namespace ?? "",
        workflowId: options.workflowId ?? "",
        runId: options.runId ?? "",
        status: options.status ?? ActivityStatus.UNSPECIFIED,
        orderBy: options.orderBy ?? "",
        pageSize: options.pageSize ?? 0,
        pageToken: options.pageToken ?? "",
      }),
    );
    return {
      records: response.records,
      nextPageToken: response.nextPageToken,
    };
  }

  async dueTimers(namespace: string, now: Date): Promise<DueTimer[]> {
    const response = await this.client.dueTimers(
      create(RecordQueryServiceDueTimersRequestSchema, {
        namespace,
        now: timestampFromDate(now),
      }),
    );
    return response.due;
  }

  async sweep(options: SweepOptions): Promise<number> {
    const response = await this.client.sweep(
      create(SweepRequestSchema, {
        namespace: options.namespace ?? "",
        now: timestampFromDate(options.now),
        maxAge: durationFromMs(options.maxAgeMs),
      }),
    );
    return response.deleted;
  }
}
