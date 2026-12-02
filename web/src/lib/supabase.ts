import { createClient, type SupabaseClient } from "@supabase/supabase-js";
import { config, supabaseConfigured } from "../config";

/** null when Supabase is not configured (mock mode or missing env). */
export const supabase: SupabaseClient | null =
  config.authMode === "supabase" && supabaseConfigured
    ? createClient(config.supabaseUrl, config.supabaseAnonKey, {
        auth: { persistSession: true, autoRefreshToken: true },
      })
    : null;
