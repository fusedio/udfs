{
  "type": "div",
  "props": {
    "style": "display:flex;flex-direction:column;gap:14px;padding:20px;height:100%;box-sizing:border-box"
  },
  "children": [
    { "type": "text", "props": { "variant": "h3", "value": "Save a result to your bucket" } },
    {
      "type": "text",
      "props": {
        "value": "Click to run save_to_s3: it writes every field over 50 acres to fd://welcome_to_fused/fields_over_50_acres.parquet. fd:// is your team's own storage on Fused."
      }
    },
    { "type": "button", "props": { "label": "Save fields to my bucket", "param": "save" } },
    {
      "type": "text",
      "props": {
        "variant": "muted",
        "value": "Until you click, save_to_s3 only lists the folder. Then run read_from_s3 (Shift + Enter) to load the file back."
      }
    }
  ]
}
