import { create } from "@bufbuild/protobuf";
import { AnySchema, durationFromMs, timestampFromDate } from "@bufbuild/protobuf/wkt";
import { describe, expect, it, vi } from "vitest";
import { ConnectQueryStore, ConnectStore } from "../src/connectstore.js";
import {
  AcquireExecutionRequestSchema,
  AcquireExecutionResponseSchema,
  ActivityRecordSchema,
  ApplyExecutionMutationsRequestSchema,
  ApplyExecutionMutationsResponseSchema,
  ClaimCapability,
  ClaimKeySchema,
  ClaimRecordSchema,
  DeliverEventResponseSchema,
  EventDeliveryCapability,
  EventDeliveryDisposition,
  EventKeySchema,
  EventRecordSchema,
  ExecutionLeaseSchema,
  ExecutionMutationSchema,
  ExecutionOperationReceiptSchema,
  ExecutionTokenSchema,
  FencedExecutionCapability,
  FencedExecutionOptionsSchema,
  GetExecutionOperationRequestSchema,
  GetExecutionOperationResponseSchema,
  GetStoreCapabilitiesResponseSchema,
  GetWorkflowResponseSchema,
  ListClaimsResponseSchema,
  ListWorkflowsResponseSchema,
  RecordQueryServiceDueTimersResponseSchema,
  RecordSchemaVersion,
  ReleaseExecutionRequestSchema,
  ReleaseExecutionResponseSchema,
  RenewExecutionRequestSchema,
  RenewExecutionResponseSchema,
  SweepResponseSchema,
  TimerKeySchema,
  WorkflowKeySchema,
  WorkflowRecordSchema,
  WorkflowStatus,
  type RecordQueryClient,
  type RecordStoreClient,
} from "../src/index.js";

describe("ConnectStore", () => {
  it.each([0, 1, 99])("handles non-atomic or unknown fencing capability %i", async (remote) => {
    const store = new ConnectStore({
      getStoreCapabilities: async () => create(GetStoreCapabilitiesResponseSchema, {
        fencedExecutionCapability: remote,
      }),
    } as unknown as RecordStoreClient);
    if (remote === 0 || remote === 1) {
      await expect(store.fencedExecutionCapability()).resolves.toBe(
        FencedExecutionCapability.UNSUPPORTED,
      );
      await expect(store.fencedExecutionCapabilities()).resolves.toEqual({
        capability: FencedExecutionCapability.UNSUPPORTED,
        storeIncarnation: "",
      });
    } else {
      await expect(store.fencedExecutionCapability()).rejects.toThrow("fenced execution");
    }
  });

  it("rejects ATOMIC_RUN_MUTATIONS when store incarnation is missing or oversized", async () => {
    for (const badIncarnation of ["", "x".repeat(257)]) {
      const store = new ConnectStore({
        getStoreCapabilities: async () => create(GetStoreCapabilitiesResponseSchema, {
          fencedExecutionCapability: FencedExecutionCapability.ATOMIC_RUN_MUTATIONS,
          fencedExecutionStoreIncarnation: badIncarnation,
        }),
      } as unknown as RecordStoreClient);
      await expect(store.fencedExecutionCapabilities()).rejects.toThrow("store incarnation");
    }
  });

  it("exposes ATOMIC_RUN_MUTATIONS capability with validated store incarnation", async () => {
    const store = new ConnectStore({
      getStoreCapabilities: async () => create(GetStoreCapabilitiesResponseSchema, {
        fencedExecutionCapability: FencedExecutionCapability.ATOMIC_RUN_MUTATIONS,
        fencedExecutionStoreIncarnation: "inc-ts-1",
      }),
    } as unknown as RecordStoreClient);

    await expect(store.fencedExecutionCapabilities()).resolves.toEqual({
      capability: FencedExecutionCapability.ATOMIC_RUN_MUTATIONS,
      storeIncarnation: "inc-ts-1",
    });
    await expect(store.fencedExecutionCapability()).resolves.toBe(
      FencedExecutionCapability.ATOMIC_RUN_MUTATIONS,
    );
  });

  it("forwards all five fenced execution RPCs with receipt validation", async () => {
    const key = create(WorkflowKeySchema, {
      namespace: "default",
      workflowId: "wf-fenced",
      runId: "run-1",
    });
    const token = create(ExecutionTokenSchema, {
      key,
      storeIncarnation: "inc-ts-1",
      generation: 1n,
      ownerId: "worker-1",
      acquisitionId: "acq-1",
    });
    const lease = create(ExecutionLeaseSchema, {
      token,
      observedAt: timestampFromDate(new Date("2026-07-22T00:00:00Z")),
      expiresAt: timestampFromDate(new Date("2026-07-22T00:00:30Z")),
    });
    const digest = new Uint8Array(32).fill(7);

    const acqReceipt = create(ExecutionOperationReceiptSchema, {
      key,
      operationId: "op-acq",
      storeIncarnation: "inc-ts-1",
      requestSha256: digest,
      result: { case: "acquired", value: lease },
    });
    const renewReceipt = create(ExecutionOperationReceiptSchema, {
      key,
      operationId: "op-ren",
      storeIncarnation: "inc-ts-1",
      requestSha256: digest,
      result: { case: "renewed", value: lease },
    });
    const applyReceipt = create(ExecutionOperationReceiptSchema, {
      key,
      operationId: "op-apply",
      storeIncarnation: "inc-ts-1",
      requestSha256: digest,
      result: { case: "applied", value: { results: [] } },
    });
    const releaseReceipt = create(ExecutionOperationReceiptSchema, {
      key,
      operationId: "op-rel",
      storeIncarnation: "inc-ts-1",
      requestSha256: digest,
      result: { case: "released", value: token },
    });

    const acquireExecution = vi.fn(async () =>
      create(AcquireExecutionResponseSchema, { receipt: acqReceipt }),
    );
    const renewExecution = vi.fn(async () =>
      create(RenewExecutionResponseSchema, { receipt: renewReceipt }),
    );
    const applyExecutionMutations = vi.fn(async () =>
      create(ApplyExecutionMutationsResponseSchema, { receipt: applyReceipt }),
    );
    const releaseExecution = vi.fn(async () =>
      create(ReleaseExecutionResponseSchema, { receipt: releaseReceipt }),
    );
    const getExecutionOperation = vi.fn(async () =>
      create(GetExecutionOperationResponseSchema, { found: true, receipt: acqReceipt }),
    );

    const store = new ConnectStore({
      acquireExecution,
      renewExecution,
      applyExecutionMutations,
      releaseExecution,
      getExecutionOperation,
    } as unknown as RecordStoreClient);

    const acqReq = create(AcquireExecutionRequestSchema, {
      key,
      options: create(FencedExecutionOptionsSchema, {
        ownerId: "worker-1",
        acquisitionId: "acq-1",
        leaseDuration: durationFromMs(30_000),
      }),
      operationId: "op-acq",
      storeIncarnation: "inc-ts-1",
    });
    await expect(store.acquireExecution(acqReq)).resolves.toEqual(
      create(AcquireExecutionResponseSchema, { receipt: acqReceipt }),
    );

    const renReq = create(RenewExecutionRequestSchema, {
      token,
      leaseDuration: durationFromMs(30_000),
      operationId: "op-ren",
    });
    await expect(store.renewExecution(renReq)).resolves.toEqual(
      create(RenewExecutionResponseSchema, { receipt: renewReceipt }),
    );

    const applyReq = create(ApplyExecutionMutationsRequestSchema, {
      token,
      operationId: "op-apply",
      mutations: [
        create(ExecutionMutationSchema, {
          mutation: {
            case: "putWorkflow",
            value: create(WorkflowRecordSchema, { key, status: WorkflowStatus.COMPLETED }),
          },
        }),
      ],
    });
    await expect(store.applyExecutionMutations(applyReq)).resolves.toEqual(
      create(ApplyExecutionMutationsResponseSchema, { receipt: applyReceipt }),
    );

    const relReq = create(ReleaseExecutionRequestSchema, {
      token,
      operationId: "op-rel",
    });
    await expect(store.releaseExecution(relReq)).resolves.toEqual(
      create(ReleaseExecutionResponseSchema, { receipt: releaseReceipt }),
    );

    const getOpReq = create(GetExecutionOperationRequestSchema, {
      key,
      storeIncarnation: "inc-ts-1",
      operationId: "op-acq",
    });
    await expect(store.getExecutionOperation(getOpReq)).resolves.toEqual(
      create(GetExecutionOperationResponseSchema, { found: true, receipt: acqReceipt }),
    );

    expect(acquireExecution).toHaveBeenCalledTimes(1);
    expect(renewExecution).toHaveBeenCalledTimes(1);
    expect(applyExecutionMutations).toHaveBeenCalledTimes(1);
    expect(releaseExecution).toHaveBeenCalledTimes(1);
    expect(getExecutionOperation).toHaveBeenCalledTimes(1);
  });

  it("rejects malformed fenced execution responses missing receipts", async () => {
    const store = new ConnectStore({
      acquireExecution: async () => create(AcquireExecutionResponseSchema, {}),
      renewExecution: async () => create(RenewExecutionResponseSchema, {}),
      releaseExecution: async () => create(ReleaseExecutionResponseSchema, {}),
      applyExecutionMutations: async () => create(ApplyExecutionMutationsResponseSchema, {}),
      getExecutionOperation: async () =>
        create(GetExecutionOperationResponseSchema, { found: true }),
    } as unknown as RecordStoreClient);

    await expect(
      store.acquireExecution(create(AcquireExecutionRequestSchema, {})),
    ).rejects.toThrow("missing receipt");
    await expect(
      store.renewExecution(create(RenewExecutionRequestSchema, {})),
    ).rejects.toThrow("missing receipt");
    await expect(
      store.releaseExecution(create(ReleaseExecutionRequestSchema, {})),
    ).rejects.toThrow("missing receipt");
    await expect(
      store.applyExecutionMutations(create(ApplyExecutionMutationsRequestSchema, {})),
    ).rejects.toThrow("missing receipt");
    await expect(
      store.getExecutionOperation(create(GetExecutionOperationRequestSchema, {})),
    ).rejects.toThrow("found=true");
  });

  it("returns undefined for missing workflow records", async () => {
    const key = create(WorkflowKeySchema, {
      namespace: "default",
      workflowId: "refresh:prices",
      runId: "run-1",
    });
    const getWorkflow = vi.fn(async () =>
      create(GetWorkflowResponseSchema, { found: false }),
    );
    const store = new ConnectStore({ getWorkflow } as unknown as RecordStoreClient);

    await expect(store.getWorkflow(key)).resolves.toBeUndefined();
    expect(getWorkflow).toHaveBeenCalledWith(expect.objectContaining({ key }));
  });

  it("returns workflow records when found", async () => {
    const key = create(WorkflowKeySchema, {
      namespace: "default",
      workflowId: "refresh:prices",
      runId: "run-1",
    });
    const record = create(WorkflowRecordSchema, {
      key,
      status: WorkflowStatus.COMPLETED,
    });
    const getWorkflow = vi.fn(async () =>
      create(GetWorkflowResponseSchema, { found: true, record }),
    );
    const store = new ConnectStore({ getWorkflow } as unknown as RecordStoreClient);

    await expect(store.getWorkflow(key)).resolves.toEqual(record);
  });

  it("exposes store claim capability", async () => {
    const getStoreCapabilities = vi.fn(async () =>
      create(GetStoreCapabilitiesResponseSchema, {
        claimCapability: ClaimCapability.CREATE_ONLY_CLAIMS,
      }),
    );
    const store = new ConnectStore({
      getStoreCapabilities,
    } as unknown as RecordStoreClient);

    await expect(store.claimCapability()).resolves.toBe(
      ClaimCapability.CREATE_ONLY_CLAIMS,
    );
  });

  it.each([
    {
      name: "maps an unspecified capability to no atomic create",
      remote: EventDeliveryCapability.UNSPECIFIED,
      expected: EventDeliveryCapability.NO_ATOMIC_CREATE,
    },
    {
      name: "returns no atomic create",
      remote: EventDeliveryCapability.NO_ATOMIC_CREATE,
      expected: EventDeliveryCapability.NO_ATOMIC_CREATE,
    },
    {
      name: "returns create-only delivery",
      remote: EventDeliveryCapability.CREATE_ONLY,
      expected: EventDeliveryCapability.CREATE_ONLY,
    },
  ])("$name", async ({ remote, expected }) => {
    const getStoreCapabilities = vi.fn(async () =>
      create(GetStoreCapabilitiesResponseSchema, {
        eventDeliveryCapability: remote,
      }),
    );
    const store = new ConnectStore({
      getStoreCapabilities,
    } as unknown as RecordStoreClient);

    await expect(store.eventDeliveryCapability()).resolves.toBe(expected);
  });

  it("rejects an unknown event delivery capability", async () => {
    const getStoreCapabilities = vi.fn(async () =>
      create(GetStoreCapabilitiesResponseSchema, {
        eventDeliveryCapability: 99 as EventDeliveryCapability,
      }),
    );
    const store = new ConnectStore({
      getStoreCapabilities,
    } as unknown as RecordStoreClient);

    await expect(store.eventDeliveryCapability()).rejects.toThrow(
      "invalid event delivery capability 99",
    );
  });

  it.each([
    EventDeliveryDisposition.CREATED,
    EventDeliveryDisposition.IDEMPOTENT,
  ])("delivers an event with disposition %s", async (disposition) => {
    const record = deliverableEventRecord();
    const deliverEvent = vi.fn(async () =>
      create(DeliverEventResponseSchema, { disposition }),
    );
    const store = new ConnectStore({ deliverEvent } as unknown as RecordStoreClient);

    await expect(store.deliverEvent(record)).resolves.toBe(disposition);
    expect(deliverEvent).toHaveBeenCalledWith(expect.objectContaining({ record }));
  });

  it("rejects an invalid event delivery disposition", async () => {
    const deliverEvent = vi.fn(async () =>
      create(DeliverEventResponseSchema, {
        disposition: EventDeliveryDisposition.UNSPECIFIED,
      }),
    );
    const store = new ConnectStore({ deliverEvent } as unknown as RecordStoreClient);

    await expect(store.deliverEvent(deliverableEventRecord())).rejects.toThrow(
      "invalid event delivery disposition 0",
    );
  });

  it.each([
    {
      name: "schema version",
      record: create(EventRecordSchema, {
        ...deliverableEventRecord(),
        schemaVersion: RecordSchemaVersion.UNSPECIFIED,
      }),
      message: "schema version",
    },
    {
      name: "key",
      record: create(EventRecordSchema, {
        ...deliverableEventRecord(),
        key: undefined,
      }),
      message: "key is required",
    },
    {
      name: "payload",
      record: create(EventRecordSchema, {
        ...deliverableEventRecord(),
        payload: undefined,
      }),
      message: "payload is required",
    },
    {
      name: "received_at",
      record: create(EventRecordSchema, {
        ...deliverableEventRecord(),
        receivedAt: undefined,
      }),
      message: "received_at is required",
    },
  ])("rejects an event record with an invalid $name", async ({ record, message }) => {
    const deliverEvent = vi.fn();
    const store = new ConnectStore({ deliverEvent } as unknown as RecordStoreClient);

    await expect(store.deliverEvent(record)).rejects.toThrow(message);
    expect(deliverEvent).not.toHaveBeenCalled();
  });

  it("lists claims within one workflow run", async () => {
    const key = create(WorkflowKeySchema, {
      namespace: "default",
      workflowId: "refresh:prices",
      runId: "run-1",
    });
    const record = create(ClaimRecordSchema, {
      key: create(ClaimKeySchema, {
        namespace: key.namespace,
        workflowId: key.workflowId,
        runId: key.runId,
        claimId: "workflow:execution",
      }),
    });
    const listClaims = vi.fn(async () =>
      create(ListClaimsResponseSchema, { records: [record] }),
    );
    const store = new ConnectStore({ listClaims } as unknown as RecordStoreClient);

    await expect(store.listClaims(key)).resolves.toEqual([record]);
    expect(listClaims).toHaveBeenCalledWith(expect.objectContaining({ key }));
  });
});

function deliverableEventRecord() {
  return create(EventRecordSchema, {
    schemaVersion: RecordSchemaVersion.EVENT,
    key: create(EventKeySchema, {
      namespace: "default",
      workflowId: "refresh:prices",
      runId: "run-1",
      eventId: "approval",
    }),
    payload: create(AnySchema, {
      typeUrl: "type.googleapis.com/google.protobuf.StringValue",
      value: new Uint8Array([10, 8, 97, 112, 112, 114, 111, 118, 101, 100]),
    }),
    receivedAt: timestampFromDate(new Date("2026-07-22T00:00:00Z")),
  });
}

describe("ConnectQueryStore", () => {
  it("lists indexed workflows with pagination metadata", async () => {
    const key = create(WorkflowKeySchema, {
      namespace: "default",
      workflowId: "refresh:prices",
      runId: "run-1",
    });
    const record = create(WorkflowRecordSchema, {
      key,
      status: WorkflowStatus.IN_PROGRESS,
    });
    const listWorkflows = vi.fn(async () =>
      create(ListWorkflowsResponseSchema, {
        records: [record],
        nextPageToken: "page-2",
      }),
    );
    const query = new ConnectQueryStore({
      listWorkflows,
    } as unknown as RecordQueryClient);

    await expect(
      query.listWorkflows({
        namespace: "default",
        status: WorkflowStatus.IN_PROGRESS,
        pageSize: 25,
      }),
    ).resolves.toEqual({
      records: [record],
      nextPageToken: "page-2",
    });
    expect(listWorkflows).toHaveBeenCalledWith(
      expect.objectContaining({
        namespace: "default",
        status: WorkflowStatus.IN_PROGRESS,
        pageSize: 25,
      }),
    );
  });

  it("converts Date and millisecond duration inputs for query RPCs", async () => {
    const now = new Date("2026-07-07T12:00:00.000Z");
    const seconds = BigInt(Math.floor(now.getTime() / 1000));
    const sweep = vi.fn(async () =>
      create(SweepResponseSchema, { deleted: 3 }),
    );
    const dueTimers = vi.fn(async () =>
      create(RecordQueryServiceDueTimersResponseSchema, {
        due: [
          {
            key: create(TimerKeySchema, {
              namespace: "default",
              workflowId: "refresh:prices",
              runId: "run-1",
              timerId: "timer-1",
            }),
          },
        ],
      }),
    );
    const query = new ConnectQueryStore({
      sweep,
      dueTimers,
    } as unknown as RecordQueryClient);

    await expect(
      query.sweep({ namespace: "default", now, maxAgeMs: 60_000 }),
    ).resolves.toBe(3);
    await expect(query.dueTimers("default", now)).resolves.toHaveLength(1);
    expect(sweep).toHaveBeenCalledWith(
      expect.objectContaining({
        namespace: "default",
        now: expect.objectContaining({ seconds }),
        maxAge: expect.objectContaining({ seconds: 60n }),
      }),
    );
    expect(dueTimers).toHaveBeenCalledWith(
      expect.objectContaining({
        namespace: "default",
        now: expect.objectContaining({ seconds }),
      }),
    );
  });

  it("keeps generated record construction available to callers", () => {
    const activity = create(ActivityRecordSchema, {});

    expect(activity).toBeDefined();
  });
});
