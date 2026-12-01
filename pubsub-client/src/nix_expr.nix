let
  flakeUri = "{}?narHash={}";
  gatherInputs =
    f:
    map (
      n:
      let
        v = f.inputs.${{n}};
        subinputs = if v ? inputs then gatherInputs v else [ ];
      in

      [ v.outPath ] ++ subinputs
    ) (builtins.attrNames f.inputs);
  flattenRec = l: builtins.concatLists (map (x: if builtins.isList x then flattenRec x else [ x ]) l);
  uniqueStrings =
    l:
    builtins.attrNames (
      builtins.listToAttrs (
        map (x: {{
          name = builtins.unsafeDiscardStringContext x;
          value = {{ }};
        }}) l
      )
    );
in
uniqueStrings (flattenRec (gatherInputs (builtins.getFlake flakeUri)))
