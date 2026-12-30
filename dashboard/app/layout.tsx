import type { ReactNode } from "react";
import "./globals.css";

export const metadata = { title: "hookforge" };

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body>
        <a className="skip" href="#content">Skip to content</a>
        <header>
          <strong>hookforge</strong>
          <nav aria-label="Main"><a href="/">Endpoints</a></nav>
        </header>
        <main id="content" tabIndex={-1}>{children}</main>
      </body>
    </html>
  );
}
