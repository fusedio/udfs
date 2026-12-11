### Call a UDF from anywhere

- **Share link**: ⋮ on the node → *Open in…* → *Share link*. The URL runs the UDF; pass its parameters in the URL.
- **Terminal**, with the Fused CLI:
  `fused workbench run Welcome_to_Fused hello_world --name=Fused`
- **Another UDF** on this canvas:
  `fused.load("hello_world")(name="Fused")`
