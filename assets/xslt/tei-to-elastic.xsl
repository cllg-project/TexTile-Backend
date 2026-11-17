<?xml version="1.0" encoding="UTF-8"?>
<!--
  tei-to-elastic.xsl - One Elasticsearch document per passage: TEI (P5) -> JSON.

  The input is one passage fragment as dapytains hands it over (see tei-to-text.xsl); it has no
  teiHeader, so everything about the work and the edition arrives as the parameter $meta, a JSON
  object built by scripts/export_passages.py from metadata.xml and the teiHeader. It is copied
  as-is into the document (author, work, edition, corpus ...), so the same stylesheet serves any
  corpus whatever fields its metadata has.

  Passage parameters (all optional, set by the driver):
    $passages JSON array of the leaf passages the unit holds (ref, unit, level, parent_refs, prev, next,
            text, words), written through as the nested field `passages`
  $id       document id, "<text urn>:<ref>"       $ref     reference in the default tree
    $urn      text (edition) URN                    $tree    name of the tree
    $unit     citeType of the passage               $level   depth in the tree (1 = top)
    $parents  JSON array of the ancestors' refs     $prev / $next  neighbouring passage refs

  The JSON also carries what the fragment itself says: `lang` (@xml:lang of the nearest
  ancestor-or-self, else of the fragment's first div) and `verse` (the passage holds <l>), plus `chars` and
  `words` of the text.

  `text` is the plain reading text of tei-to-text.xsl ($sigla applies; notes are never included). Output: one JSON
  object, no indentation (one line, ready for NDJSON).
-->
<xsl:stylesheet version="3.0"
    xmlns:xsl="http://www.w3.org/1999/XSL/Transform"
    xmlns:xs="http://www.w3.org/2001/XMLSchema"
    xmlns:map="http://www.w3.org/2005/xpath-functions/map"
    xmlns:e="urn:cllg:elastic-functions"
    xpath-default-namespace="http://www.tei-c.org/ns/1.0"
    exclude-result-prefixes="xs map e">

  <xsl:import href="tei-to-text.xsl"/>

  <xsl:output method="json" encoding="UTF-8" indent="no"/>

  <xsl:param name="meta" as="xs:string" select="'{}'"/>
  <xsl:param name="id" as="xs:string" select="''"/>
  <xsl:param name="ref" as="xs:string" select="''"/>
  <xsl:param name="urn" as="xs:string" select="''"/>
  <xsl:param name="tree" as="xs:string" select="''"/>
  <xsl:param name="unit" as="xs:string" select="''"/>
  <xsl:param name="level" as="xs:integer" select="0"/>
  <xsl:param name="parents" as="xs:string" select="'[]'"/>
  <xsl:param name="prev" as="xs:string" select="''"/>
  <xsl:param name="next" as="xs:string" select="''"/>
  <xsl:param name="passages" as="xs:string" select="'[]'"/>

  <!-- A field is left out rather than written empty. -->
  <xsl:function name="e:when" as="map(*)">
    <xsl:param name="key" as="xs:string"/>
    <xsl:param name="value" as="item()*"/>
    <xsl:sequence select="if (exists($value) and string-join($value ! string(), '') != '') then map { $key: $value } else map {}"/>
  </xsl:function>

  <xsl:template match="/">
    <xsl:variable name="root" select="(//body/*, *)[1]"/>
    <xsl:variable name="text" as="xs:string">
      <xsl:variable name="t"><xsl:for-each select="*"><xsl:call-template name="plain-text"/></xsl:for-each></xsl:variable>
      <xsl:sequence select="string($t)"/>
    </xsl:variable>
    <xsl:variable name="lang" select="string(($root/descendant-or-self::*/@xml:lang, //@xml:lang)[1])"/>
    <xsl:sequence select="map:merge((
      parse-json($meta),
      e:when('id', $id),
      e:when('urn', $urn),
      e:when('ref', $ref),
      e:when('tree', $tree),
      e:when('unit', $unit),
      if ($level gt 0) then map { 'level': $level } else map {},
      map { 'parent_refs': parse-json($parents), 'passages': parse-json($passages) },
      e:when('prev', $prev),
      e:when('next', $next),
      e:when('lang', $lang),
      map { 'verse': exists(//l),
            'chars': string-length($text), 'words': count(tokenize($text, '\s+')[. != '']),
            'text': $text }
    ), map { 'duplicates': 'use-last' })"/>
  </xsl:template>

</xsl:stylesheet>
