// Generated from docs/api/openapi.yaml by generate-execution.mjs.
export interface paths {
    "/api/runs/action-inbox": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * @description List the current account's actionable execution items for one project.
         *     Continue with nextCursor even when items is null or empty. An empty
         *     nextCursor ends the scan. Project-wide counts are unavailable.
         */
        get: operations["listRunActionInbox"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/acknowledge-failure": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * @description Confirm the exact current failed attempt for the project without
         *     changing the Run. Submit only an item advertising acknowledge_failure.
         *     The action is supported by audited SQLite and PostgreSQL execution stores. An exact current replay by
         *     an authorized writer returns the existing acknowledgement.
         */
        post: operations["acknowledgeRunFailure"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
}
export type webhooks = Record<string, never>;
export interface components {
    schemas: {
        /** @description Version of the node displayed at the time of the decision. */
        NodeDecisionExpectation: {
            status: string;
            attempt: number;
            reworkCount: number;
        };
        Error: {
            error: string;
        };
        RunActionInboxError: {
            error: string;
            code?: string;
        };
        RunActionInboxItem: {
            kind: components["schemas"]["RunActionInboxKind"];
            projectId: string;
            runId: string;
            failureId?: string;
            runRevision: number;
            executionGeneration: number;
            nodeId?: string;
            expected?: components["schemas"]["NodeDecisionExpectation"];
            /** Format: date-time */
            createdAt: string;
            /** Format: date-time */
            updatedAt: string;
            summary: string;
            allowedActions: string[];
        };
        /** @enum {string} */
        RunActionInboxKind: "execution_approval" | "failed_run";
        RunActionInboxPage: {
            items: components["schemas"]["RunActionInboxItem"][] | null;
            nextCursor: string;
            pageCount: number;
            /** @constant */
            countStatus: "unavailable";
            total: null;
            counts: null;
        };
        RunFailureAcknowledgement: {
            projectId: string;
            failureId: string;
            runRevision: number;
            executionGeneration: number;
            nodeId?: string;
            expected?: components["schemas"]["NodeDecisionExpectation"];
        };
        RunFailureReceipt: {
            failureId: string;
            /** Format: date-time */
            acknowledgedAt: string;
        };
    };
    responses: {
        /** @description Invalid request */
        BadRequest: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Basic authentication required */
        Unauthorized: {
            headers: {
                "WWW-Authenticate"?: string;
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Operation is disabled or forbidden */
        Forbidden: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Resource not found */
        NotFound: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Resource state conflict */
        Conflict: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
    };
    parameters: {
        RunId: string;
    };
    requestBodies: never;
    headers: never;
    pathItems: never;
}
export type $defs = Record<string, never>;
export interface operations {
    listRunActionInbox: {
        parameters: {
            query: {
                projectId: string;
                kind?: components["schemas"]["RunActionInboxKind"];
                limit?: number;
                /** @description Opaque continuation for the same account, project and kind. */
                cursor?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Bounded page of actionable execution items */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RunActionInboxPage"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            409: components["responses"]["Conflict"];
            /** @description Execution source unavailable */
            503: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RunActionInboxError"];
                };
            };
        };
    };
    acknowledgeRunFailure: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["RunFailureAcknowledgement"];
            };
        };
        responses: {
            /** @description Original acknowledgement receipt */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RunFailureReceipt"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            /** @description The displayed failure is no longer current */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RunActionInboxError"];
                };
            };
            /** @description Execution source or acknowledgement unavailable */
            503: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RunActionInboxError"];
                };
            };
        };
    };
}
