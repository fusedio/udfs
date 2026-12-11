{
  "type": "div",
  "props": {
    "style": "display:flex;flex-direction:column;gap:12px;padding:16px;height:100%;box-sizing:border-box"
  },
  "children": [
    {
      "type": "div",
      "props": { "style": "display:grid;grid-template-columns:minmax(0,1fr) 180px;gap:24px;align-items:end" },
      "children": [
        {
          "type": "slider",
          "props": { "label": "Minimum field size (acres)", "param": "min_acres", "min": 0, "max": 300, "step": 10, "defaultValue": 20 }
        },
        {
          "type": "dropdown",
          "props": {
            "label": "Year mapped",
            "param": "year",
            "defaultValue": "All",
            "options": [
              { "value": "All", "label": "All" },
              { "value": "2024", "label": "2024" },
              { "value": "2025", "label": "2025" }
            ]
          }
        }
      ]
    },
    {
      "type": "div",
      "props": { "style": "display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px" },
      "children": [
        { "type": "metric", "props": { "label": "Fields", "sql": "SELECT COUNT(*) FROM {{fields}}", "format": "comma", "decimals": 0, "size": 28 } },
        { "type": "metric", "props": { "label": "Total acres", "sql": "SELECT SUM(acres) FROM {{fields}}", "format": "comma", "decimals": 0, "size": 28 } },
        { "type": "metric", "props": { "label": "Largest field (acres)", "sql": "SELECT MAX(acres) FROM {{fields}}", "format": "comma", "decimals": 0, "size": 28 } }
      ]
    },
    {
      "type": "fused-map",
      "props": {
        "style": "flex:1;min-height:0",
        "basemap": "mapbox://styles/mapbox/satellite-streets-v12",
        "basemapGroups": { "aboveData": ["label"] },
        "showBasemapSwitcher": true,
        "showControls": true,
        "showScale": true,
        "showLegend": true,
        "centerLng": -96.119,
        "centerLat": 43.311,
        "zoom": 12.3,
        "layers": [
          {
            "id": "fields",
            "name": "Fields (from filter_fields)",
            "type": "geojson",
            "udf": "{{filter_fields?min_acres=$min_acres&year=$year}}",
            "tooltip": ["field_id", "year", "acres", "perimeter_km"],
            "style": {
              "opacity": 0.8,
              "fillColor": { "type": "continuous", "attr": "acres", "palette": "Viridis", "domain": [0, 300] },
              "lineColor": [255, 255, 255],
              "lineWidth": 1
            },
            "legend": { "title": "Field size (acres)" }
          }
        ]
      }
    }
  ]
}
