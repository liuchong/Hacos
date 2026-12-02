package dev.hacos.mobile;

import android.net.Uri;
import androidx.annotation.Nullable;

/** Builds hacos:// share & notification URIs cleanly without requiring GMS at compile time. */
public final class HacosPushMessagingHelper {
    private HacosPushMessagingHelper() {}

    public static String buildShareDeepLink(@Nullable String title, @Nullable String text) {
        Uri.Builder builder = new Uri.Builder()
            .scheme("hacos")
            .authority("share");
        if (title != null && !title.trim().isEmpty()) {
            builder.appendQueryParameter("title", title.trim());
        }
        if (text != null && !text.trim().isEmpty()) {
            builder.appendQueryParameter("text", text.trim());
        }
        return builder.build().toString();
    }
}
