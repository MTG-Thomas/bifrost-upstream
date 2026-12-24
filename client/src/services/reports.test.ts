import { beforeEach, describe, expect, it, vi } from "vitest";

const { useQuery } = vi.hoisted(() => ({ useQuery: vi.fn() }));

vi.mock("@/lib/api-client", () => ({ $api: { useQuery } }));

import {
	useROIByOrganization,
	useROIByWorkflow,
	useROISummary,
	useROITrends,
} from "./reports";

const range = { start_date: "2026-01-01", end_date: "2026-01-31" };

beforeEach(() => useQuery.mockReset());

describe("ROI reports", () => {
	it.each([
		["all organizations", undefined, {}],
		["global data", null, { scope: "global" }],
		["one organization", "org-1", { scope: "org-1" }],
	])("scopes reports to %s", (_name, scope, scopeQuery) => {
		useROISummary(range.start_date, range.end_date, scope);
		useROIByWorkflow(range.start_date, range.end_date, scope);
		useROITrends(range.start_date, range.end_date, "week", scope);

		const query = { ...range, ...scopeQuery };
		expect(useQuery.mock.calls).toEqual([
			["get", "/api/reports/roi/summary", { params: { query } }],
			["get", "/api/reports/roi/by-workflow", { params: { query } }],
			[
				"get",
				"/api/reports/roi/trends",
				{ params: { query: { ...query, granularity: "week" } } },
			],
		]);
	});

	it("requests every organization in the organization report", () => {
		useROIByOrganization(range.start_date, range.end_date);

		expect(useQuery).toHaveBeenCalledWith(
			"get",
			"/api/reports/roi/by-organization",
			{ params: { query: range } },
		);
	});
});
