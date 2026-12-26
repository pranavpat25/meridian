import { useState } from "react";
import LiveMap from "./LiveMap.jsx";
import Mappings from "./Mappings.jsx";

const PAGES = { map: ["Live map", LiveMap], mappings: ["Mappings", Mappings] };

export default function App() {
  const [page, setPage] = useState(
    window.location.hash === "#mappings" ? "mappings" : "map",
  );
  const Page = PAGES[page][1];
  return (
    <>
      <header>
        <h1>Meridian</h1>
        {Object.entries(PAGES).map(([name, [label]]) => (
          <a
            key={name}
            href={`#${name}`}
            className={name === page ? "current" : ""}
            onClick={() => setPage(name)}
          >
            {label}
          </a>
        ))}
      </header>
      <Page />
    </>
  );
}
