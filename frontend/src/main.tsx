import React from "react";
import ReactDOM from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import App from "./App";
import "./fonts.css";
import "./index.css";
import { initAnalytics } from "./lib/analytics";
import { loadInstance } from "./lib/instance";

// Privacy-respecting analytics (Phase 89): cookie-less GoatCounter, live
// host only, all paths canonicalised so no LEI/query string is recorded.
initAnalytics();

// The instance's name, switches and source count (Step 2 of "OpenCheck
// Out"). Until it answers the page reads as opencheck.world does.
void loadInstance();

const queryClient = new QueryClient();

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <QueryClientProvider client={queryClient}>
      <App />
    </QueryClientProvider>
  </React.StrictMode>
);
