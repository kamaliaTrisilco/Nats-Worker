import { describe, it, expect, vi } from "vitest";
import jwt from "jsonwebtoken";

// Mock environment
process.env.JWT_SECRET = "test-secret";

describe("Auth Logic", () => {
    it("should verify a valid token", () => {
        const payload = { id: 123, role: "admin" };
        const token = jwt.sign(payload, process.env.JWT_SECRET);
        
        const decoded = jwt.verify(token, process.env.JWT_SECRET);
        expect(decoded.id).toBe(123);
    });

    it("should throw on invalid token", () => {
        const token = "invalid.token.here";
        expect(() => {
            jwt.verify(token, process.env.JWT_SECRET);
        }).toThrow();
    });
});
