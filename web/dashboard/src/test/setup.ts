import "@testing-library/jest-dom";
import { beforeEach } from "vitest";
import { clearQueryCache } from "@/lib/api";

beforeEach(() => clearQueryCache());
