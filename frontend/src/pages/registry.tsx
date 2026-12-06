/**
 * Page components for routes marked "available" in src/navigation/routes.ts. A route without
 * an entry here renders <PlaceholderPage>.
 */
import type { ComponentType } from "react";
import { OverviewPage } from "./OverviewPage";

export const PAGES: Record<string, ComponentType> = {
  "/overview": OverviewPage,
};
