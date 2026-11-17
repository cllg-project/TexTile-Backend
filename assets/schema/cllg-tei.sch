<?xml version="1.0" encoding="utf-8"?>
<schema xmlns="http://purl.oclc.org/dsdl/schematron" queryBinding="xslt2">
   <title>ISO Schematron rules</title>
   <!-- This file generated 2026-10-27T14:14:30Z by 'extract-isosch.xsl'. -->
   <!-- ********************* -->
   <!-- namespaces, declared: -->
   <!-- ********************* -->

   <!-- ********************* -->
   <!-- namespaces, implicit: -->
   <!-- ********************* -->
   <ns prefix="tei" uri="http://www.tei-c.org/ns/1.0"/>
   <!-- ************ -->
   <!-- constraints: -->
   <!-- ************ -->
   <pattern id="schematron-constraint-cllg-tei-att.cmc-generatedBy-CMC_generatedBy_within_post-1">
      <rule context="tei:*[@generatedBy]">
         <assert test="ancestor-or-self::tei:post">The @generatedBy attribute is for use within a &lt;post&gt; element.</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.datable.w3c-att-datable-w3c-when-2">
      <rule context="tei:*[@when]">
         <report test="@notBefore|@notAfter|@from|@to" role="nonfatal">The @when attribute cannot be used with any other att.datable.w3c attributes.</report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.datable.w3c-att-datable-w3c-from-3">
      <rule context="tei:*[@from]">
         <report test="@notBefore" role="nonfatal">The @from and @notBefore attributes cannot be used together.</report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.datable.w3c-att-datable-w3c-to-4">
      <rule context="tei:*[@to]">
         <report test="@notAfter" role="nonfatal">The @to and @notAfter attributes cannot be used together.</report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.global.source-source-only_1_ODD_source-5">
      <rule context="tei:*[@source]">
         <let name="srcs" value="tokenize( normalize-space(@source),' ')"/>
         <report test="(   self::tei:classRef                                 | self::tei:dataRef                                 | self::tei:elementRef                                 | self::tei:macroRef                                 | self::tei:moduleRef                                 | self::tei:schemaSpec )                                   and                                   $srcs[2]">
              When used on a schema description element (like
              &lt;<value-of select="name(.)"/>&gt;), the @source attribute
              should have only 1 value. (This one has <value-of select="count($srcs)"/>.)
            </report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.pointing-targetLang-targetLang-6">
      <rule context="tei:*[not(self::tei:schemaSpec)][@targetLang]">
         <assert test="@target">@targetLang should only be used on &lt;<name/>&gt; if @target is specified.</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.spanning-spanTo-spanTo-points-to-following-7">
      <rule context="tei:*[ starts-with( @spanTo, '#') ]">
         <assert test="id( substring( @spanTo, 2 ) ) &gt;&gt; .">
              The element indicated by @spanTo (<value-of select="@spanTo"/>) must follow the current &lt;<name/>&gt; element.
            </assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.typed-subtypeTyped-8">
      <rule context="tei:*[@subtype]">
         <assert test="@type">
          The &lt;<name/>&gt; element should not be categorized in detail with @subtype unless also categorized in general with @type.
        </assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-att.calendarSystem-calendar-calendar_attr_on_empty_element-9">
      <rule context="tei:*[@calendar]">
         <assert test="string-length( normalize-space(.) ) gt 0"> @calendar indicates one or more
              systems or calendars to which the date represented by the content of this element belongs,
              but this &lt;<name/>&gt; element has no textual content.</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-p-abstractModel-structure-p-in-ab-or-p-10">
      <rule context="tei:p">
         <report test="(ancestor::tei:ab or ancestor::tei:p) and                        not( ancestor::tei:floatingText                           | parent::tei:exemplum                           | parent::tei:item                           | parent::tei:note                           | parent::tei:q                           | parent::tei:quote                           | parent::tei:remarks                           | parent::tei:said                           | parent::tei:sp                           | parent::tei:stage                           | parent::tei:cell                           | parent::tei:figure )">
          Abstract model violation: Paragraphs may not occur inside other paragraphs or &lt;ab&gt; elements.
        </report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-p-abstractModel-structure-p-in-l-11">
      <rule context="tei:l//tei:p">
         <assert test="ancestor::tei:floatingText | parent::tei:figure | parent::tei:note">
          Abstract model violation: Metrical lines (&lt;l&gt; elements) may not contain higher-level structural elements such as &lt;div&gt;, &lt;p&gt;, or &lt;ab&gt;, unless &lt;p&gt; is a child of &lt;figure&gt; or &lt;note&gt;, or is a descendant of &lt;floatingText&gt;.
        </assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-ref-refAtts-12">
      <rule context="tei:ref">
         <report test="@target and @cRef">Only one of the attributes @target and @cRef may be supplied on &lt;<name/>&gt;.</report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-list-gloss-list-must-have-labels-13">
      <rule context="tei:list[@type='gloss']">
         <assert test="tei:label">
          The content of a "gloss" list should include a sequence of
          one or more pairs of a &lt;label&gt; element followed by an
          &lt;item&gt; element.
        </assert>
      </rule>
   </pattern>
   <pattern is-a="declarable">
      <param name="tde" value="tei:bibl"/>
   </pattern>
    
   <pattern is-a="declarable">
      <param name="tde" value="tei:biblStruct"/>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-l-abstractModel-structure-l-in-l-16">
      <rule context="tei:l">
         <report test="ancestor::tei:l[not(.//tei:note//tei:l[. = current()])]">Abstract model violation: Metrical lines (&lt;l&gt; elements) may not contain &lt;l&gt; or &lt;lg&gt; elements.</report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-lg-atleast1oflggapl-17">
      <rule context="tei:lg">
         <assert test="count(descendant::tei:lg|descendant::tei:l|descendant::tei:gap) &gt; 0">An &lt;lg&gt; element must contain at least one child &lt;l&gt;, &lt;lg&gt;, or &lt;gap&gt; element.</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-lg-abstractModel-structure-lg-in-l-18">
      <rule context="tei:lg">
         <report test="ancestor::tei:l[not(.//tei:note//tei:lg[. = current()])]">Abstract model violation: Lines may not contain line groups.</report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-sp-cllg-sp-who-19">
      <rule context="tei:sp[@who]">
         <assert test="substring-after(@who,'#') = //@xml:id or contains(@who,' ')">sp/@who must point to an existing xml:id.</assert>
      </rule>
   </pattern>
   <pattern is-a="declarable">
      <param name="tde" value="tei:availability"/>
   </pattern>
    
   <pattern is-a="declarable">
      <param name="tde" value="tei:sourceDesc"/>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-encodingDesc-cllg-refsdecl-present-22">
      <rule context="tei:encodingDesc">
         <assert test="tei:refsDecl">A Dapytains file needs at least one refsDecl.</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-refsDecl-cllg-refsdecl-citestructure-23">
      <rule context="tei:refsDecl">
         <assert test="tei:citeStructure">refsDecl must contain a citeStructure.</assert>
      </rule>
   </pattern>
   <pattern is-a="declarable">
      <param name="tde" value="tei:refsDecl"/>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-citeStructure-cllg-citestructure-use-25">
      <rule context="tei:citeStructure">
         <assert test="@match and @use">citeStructure needs @match and @use.</assert>
         <assert test="not(parent::tei:citeStructure) or starts-with(@match,'./') or starts-with(@match,'.//') or not(starts-with(@match,'/'))">A nested citeStructure must use a relative @match.</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-citeStructure-match-citestructure-outer-match-26">
      <rule context="tei:citeStructure[not(parent::tei:citeStructure)]">
         <assert test="starts-with(@match,'/')">An XPath in @match on the outer &lt;<name/>&gt; must start with '/'.</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-citeStructure-match-citestructure-inner-match-27">
      <rule context="tei:citeStructure[parent::tei:citeStructure]">
         <assert test="not(starts-with(@match,'/'))">An XPath in @match must not start with '/' except on the outer &lt;<name/>&gt;.</assert>
      </rule>
   </pattern>
   <pattern is-a="declarable">
      <param name="tde" value="tei:langUsage"/>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-div-cllg-div-type-29">
      <rule context="tei:div[parent::tei:body]">
         <assert test="@type">A top-level div of the body needs @type (e.g. edition, translation, textpart).</assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-div-abstractModel-structure-div-in-l-30">
      <rule context="tei:l//tei:div">
         <assert test="ancestor::tei:floatingText">
          Abstract model violation: Metrical lines (&lt;l&gt; elements) may not contain higher-level structural elements such as &lt;div&gt;, unless &lt;div&gt; is a descendant of &lt;floatingText&gt;.
        </assert>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-div-abstractModel-structure-div-in-ab-or-p-31">
      <rule context="tei:div">
         <report test="(ancestor::tei:p or ancestor::tei:ab) and not(ancestor::tei:floatingText)">
          Abstract model violation: &lt;p&gt; and &lt;ab&gt; may not contain higher-level structural elements such as &lt;div&gt;, unless &lt;div&gt; is a descendant of &lt;floatingText&gt;.
        </report>
      </rule>
   </pattern>
   <pattern id="schematron-constraint-cllg-tei-ab-abstractModel-structure-ab-in-l-32">
      <rule context="tei:l//tei:ab">
         <assert test="ancestor::tei:floatingText | parent::tei:figure | parent::tei:note">
          Abstract model violation: Metrical lines (&lt;l&gt; elements) may not contain higher-level divisions such as &lt;p&gt; or &lt;ab&gt;, unless &lt;ab&gt; is a child of &lt;figure&gt; or &lt;note&gt;, or is a descendant of &lt;floatingText&gt;.
        </assert>
      </rule>
   </pattern>
   <pattern is-a="declarable">
      <param name="tde" value="tei:listPerson"/>
   </pattern>
    
   <pattern is-a="declarable">
      <param name="tde" value="tei:particDesc"/>
   </pattern>
</schema>
