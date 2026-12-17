import { repository, wiki } from "$lib/data/links";

import "./index.css";
import { render } from "@solidjs/web";

import { Header } from "./layout/header";
import { Calls } from "./sections/calls";
import { Compression } from "./sections/compression";
import { Datagrams } from "./sections/datagrams";
import { Droppable } from "./sections/droppable";
import { Fallback } from "./sections/fallback";
import { Hero } from "./sections/hero";
import { Loss } from "./sections/loss";
import { Speed } from "./sections/speed";
import { Start } from "./sections/start";
import { Validation } from "./sections/validation";

function App() {
  return (
    <>
      <Header />
      <main>
        <Hero />
        <Calls />
        <Loss />
        <Fallback />
        <Compression />
        <Droppable />
        <Datagrams />
        <Validation />
        <Speed />
        <Start />
      </main>
      <footer class="border-t border-line-subtle">
        <div class="mx-auto flex max-w-6xl flex-wrap gap-x-6 gap-y-2 px-4 py-8 text-sm text-foreground-faint md:px-8">
          <span>TrevRPC is MIT licensed.</span>
          <a href={wiki} class="hover:text-foreground">
            Documentation
          </a>
          <a href={repository} class="hover:text-foreground">
            Source
          </a>
        </div>
      </footer>
    </>
  );
}

const root = document.getElementById("app");
if (!root) throw new Error("index.html has no #app element");

render(() => <App />, root);
