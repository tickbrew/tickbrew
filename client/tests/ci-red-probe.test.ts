import { expect, test } from "vitest";

// Throwaway probe for AC6 of S6: this check must fail so CI turns red. Never merged.
test("deliberately fails to prove CI turns red (AC6, never merged)", () => {
  expect(1 + 1).toBe(3);
});
