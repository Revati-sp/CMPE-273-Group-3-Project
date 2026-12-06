// ESLint flat config: TypeScript recommended rules and the React hooks rules.
import js from "@eslint/js";
import reactHooks from "eslint-plugin-react-hooks";
import globals from "globals";
import tseslint from "typescript-eslint";

export default tseslint.config(
  { ignores: ["dist", "node_modules"] },
  {
    files: ["**/*.{ts,tsx}"],
    extends: [js.configs.recommended, ...tseslint.configs.recommended],
    languageOptions: { ecmaVersion: 2022, globals: { ...globals.browser } },
    plugins: { "react-hooks": reactHooks },
    rules: {
      ...reactHooks.configs.recommended.rules,
      "@typescript-eslint/no-unused-vars": ["error", { argsIgnorePattern: "^_", varsIgnorePattern: "^_" }],
    },
  },
  {
    // Screens from before the application shell parse loosely typed JSON with ``any``. They are
    // kept unchanged until their component branches replace them.
    files: ["src/views/AdminView.tsx", "src/views/AgentView.tsx", "src/views/ChatPanel.tsx", "src/views/CustomerView.tsx",
      "src/views/ReplayDemoView.tsx", "src/chat/ChatConnection.ts", "src/replay/ReplayClient.ts", "src/useChat.ts", "src/api.ts",
      "src/**/*.test.ts"],
    rules: { "@typescript-eslint/no-explicit-any": "off" },
  },
);
