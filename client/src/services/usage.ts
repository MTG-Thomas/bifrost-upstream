/**
 * Types for the usage report.
 */

import type { components } from "@/lib/v1";

export type UsageReportResponse = components["schemas"]["UsageReportResponse"];
export type UsageTrend = components["schemas"]["UsageTrend"];
export type WorkflowUsage = components["schemas"]["WorkflowUsage"];
export type ConversationUsage = components["schemas"]["ConversationUsage"];
export type OrganizationUsage = components["schemas"]["OrganizationUsage"];

export type UsageSource = "executions" | "chat" | "agents" | "all";
