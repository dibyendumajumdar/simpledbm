/**
 * DO NOT REMOVE COPYRIGHT NOTICES OR THIS HEADER.
 *
 * Contributor(s):
 *
 * The Original Software is SimpleDBM (www.simpledbm.org).
 * The Initial Developer of the Original Software is Dibyendu Majumdar.
 *
 * Portions Copyright 2005-2014 Dibyendu Majumdar. All Rights Reserved.
 *
 * The contents of this file are subject to the terms of the
 * Apache License Version 2 (the "APL"). You may not use this
 * file except in compliance with the License. A copy of the
 * APL may be obtained from:
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Alternatively, the contents of this file may be used under the terms of
 * either the GNU General Public License Version 2 or later (the "GPL"), or
 * the GNU Lesser General Public License Version 2.1 or later (the "LGPL"),
 * in which case the provisions of the GPL or the LGPL are applicable instead
 * of those above. If you wish to allow use of your version of this file only
 * under the terms of either the GPL or the LGPL, and not to allow others to
 * use your version of this file under the terms of the APL, indicate your
 * decision by deleting the provisions above and replace them with the notice
 * and other provisions required by the GPL or the LGPL. If you do not delete
 * the provisions above, a recipient may use your version of this file under
 * the terms of any one of the APL, the GPL or the LGPL.
 *
 * Copies of GPL and LGPL may be obtained from:
 * http://www.gnu.org/licenses/license-list.html
 */
package org.simpledbm.rss.impl.tuple;

import java.nio.ByteBuffer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.simpledbm.rss.api.loc.Location;
import org.simpledbm.rss.api.loc.LocationFactory;
import org.simpledbm.rss.api.pm.PageId;

/**
 * Factory for creating TupleIds.
 * 
 * @author Dibyendu Majumdar
 * @since 08-Dec-2005
 */
public class TupleIdFactory implements LocationFactory {
    private static final Pattern TEXT = Pattern.compile(
            "TupleId\\(ns=" + TupleId.NAMESPACE
                    + ", pageId=PageId\\((-?\\d+),(-?\\d+)\\), slot=(-?\\d+)\\)");

    public Location newLocation() {
        return new TupleId();
    }

    public TupleId newTupleId(PageId pageId, int slotNumber) {
        return new TupleId(pageId, slotNumber);
    }

    public Location newLocation(ByteBuffer bb) {
        return new TupleId(bb);
    }

    /** Parses the diagnostic representation produced by {@link TupleId#toString()}. */
    public Location newLocation(String s) {
        Matcher match = TEXT.matcher(s);
        if (!match.matches()) {
            throw new IllegalArgumentException("Invalid TupleId representation");
        }
        PageId page = new PageId(Integer.parseInt(match.group(1)),
                Integer.parseInt(match.group(2)));
        return newTupleId(page, Integer.parseInt(match.group(3)));
    }
}
