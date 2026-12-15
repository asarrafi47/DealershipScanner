// Deep bug audit (scripts/audit/deep_bug_audit.py): ESLint's recommended rules over the browser scripts.
// The files are plain scripts loaded one after another, so a few names are defined by an earlier
// script or by the page itself; they are declared here instead of being counted as undefined.
import js from "@eslint/js";
import globals from "globals";

export default [
  { ignores: ["**/node_modules/**", "**/*.min.js", "frontend/static/vendor/**"] },
  js.configs.recommended,
  {
    files: ["frontend/static/**/*.js"],
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: "script",
      globals: {
        ...globals.browser,
        // Leaflet (frontend/static/vendor) and the data the page templates inline.
        L: "readonly",
        SC: "writable",
        CP: "writable",
        DSMapTiles: "readonly",
        INITIAL_GRID_CARS: "readonly",
        COUNTRY_TO_MAKES: "readonly",
        CAR_ROWS: "readonly",
        PACKAGE_ROWS: "readonly",
        zipCoordsJS: "readonly",
        haversineJS: "readonly",
      },
    },
  },
];
